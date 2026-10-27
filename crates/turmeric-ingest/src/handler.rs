//! The HTTP surface: `POST /_turmeric/e`, its CORS preflight, and the health
//! check. A handler does I/O and maps outcomes to responses; every acceptance
//! rule lives in [`crate::pipeline`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use async_nats::header::{HeaderMap, NATS_MESSAGE_ID};
use axum::{
    Router,
    body::Body,
    extract::{Path, Query, Request, State},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use bytes::Bytes;
use http_body_util::LengthLimitError;
use serde::Deserialize;
use serde_json::json;
use turmeric_protocol::ingest_subject;
use turmeric_telemetry::Metrics;

use crate::normalize::RequestFacts;
use crate::pipeline::{self, KeyLookup, Limits, ProjectIdentity, Rejection};
use crate::sdk_asset;

pub use crate::sdk_asset::{SdkAsset, asset_response};

/// Shared by every request: the project cache, the caps, and the connection
/// that publishes accepted batches.
#[derive(Clone)]
pub struct AppState {
    pub limits: Arc<Limits>,
    /// The required control-plane cache. Every request authenticates against a
    /// project resolved here; there is no deployment-configured fallback.
    pub projects: Arc<turmeric_control::ProjectCache>,
    /// `None` when the role has not connected yet. Acceptance rules run
    /// without it; a batch that passes them is refused as unavailable rather
    /// than published, which is how the rejection-metric test drives the
    /// router with no NATS server.
    pub jetstream: Option<async_nats::jetstream::Context>,
    pub body_timeout: Duration,
    pub max_raw_bytes: usize,
    /// The server's `max_payload`, read once after connecting. Reading it per
    /// request would couple every request to the live client.
    pub max_payload: usize,
    /// Ingest/NATS metrics (spec §18). Injected so tests record into a
    /// fresh in-memory handle instead of the process-global one.
    pub metrics: Metrics,
    /// Object storage for chunks, assets and wrapped DEKs. `None` in tests
    /// that only exercise the batch endpoint; the chunk route then answers 503.
    pub objects: Option<turmeric_objects::Storage>,
    /// Project KEKs and the replay caps. `None` when no KEK is configured.
    pub replay: Option<ReplayState>,
    /// Process-scoped batch admission. `None` in tests that are not proving
    /// quotas; production always installs the one evaluator shared by the
    /// process. Replay does not use it.
    pub quota: Option<Arc<crate::batch_quota::Adapter>>,
}

/// What the chunk route needs beyond the batch route: the caps, the active KEK
/// and a lookup for every KEK that may have wrapped an existing session DEK.
#[derive(Clone)]
pub struct ReplayState {
    pub limits: crate::replay::ReplayLimits,
    pub active: turmeric_protocol::replay_crypto::Kek,
    pub lookup: turmeric_store::replay::KekLookup,
}

#[derive(Deserialize)]
struct IngestQuery {
    t: Option<String>,
    c: Option<String>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/_turmeric/e", post(ingest).options(preflight))
        .route("/_turmeric/r", post(replay_chunk).options(preflight))
        .merge(asset_router())
        .route("/healthz", get(healthz))
        .with_state(state)
}

/// Immutable embedded SDK routes, also usable without ingest service state.
pub fn asset_router<S: Clone + Send + Sync + 'static>() -> Router<S> {
    Router::new().route("/_turmeric/s/{file}", get(asset_get).head(asset_head))
}

async fn asset_get(Path(file): Path<String>) -> Response {
    asset_response(sdk_asset::assets(), &file, false)
}

async fn asset_head(Path(file): Path<String>) -> Response {
    asset_response(sdk_asset::assets(), &file, true)
}

async fn healthz() -> StatusCode {
    StatusCode::OK
}

async fn preflight(
    State(state): State<AppState>,
    Query(query): Query<IngestQuery>,
    request: Request,
) -> Response {
    let state = match project_state(
        &state,
        &query,
        request.headers().get(header::ORIGIN).cloned(),
    )
    .await
    {
        Ok(state) => state,
        Err(response) => return *response,
    };
    let origin = request.headers().get(header::ORIGIN).cloned();
    let mut response = StatusCode::NO_CONTENT.into_response();
    allow_origin(
        &state.project.allowed_origins,
        origin.as_ref(),
        &mut response,
    );
    let headers = response.headers_mut();
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("POST, OPTIONS"),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("content-type, content-encoding"),
    );
    response
}

/// What one request needs after its token names a project: that project's
/// database identity and the key ring of the resolved project.
pub struct Resolved {
    pub project_id: uuid::Uuid,
    pub project: ProjectIdentity,
    pub keys: Arc<KeyLookup>,
}

/// Claims route the lookup only. Authenticate before applying project origins
/// or allowing any downstream code to consume the resolved project identity.
async fn project_state(
    state: &AppState,
    query: &IngestQuery,
    origin: Option<HeaderValue>,
) -> Result<Resolved, Box<Response>> {
    let origin = origin.as_ref();
    // Unauthenticated routing hints must not disclose project existence or
    // origins through response bodies, status codes, or CORS headers.
    let denied = || {
        Box::new(reject(
            state,
            &[],
            None,
            Rejection::Token(turmeric_token::TokenError::BadSignature),
        ))
    };
    let token = query.t.as_deref().unwrap_or_default();
    let claims = turmeric_token::unverified_claims(token).map_err(|_| denied())?;
    let project = state
        .projects
        .resolve(&claims.project)
        .await
        .map_err(|_| Box::new(finish(state, &[], None, StatusCode::SERVICE_UNAVAILABLE)))?
        .ok_or_else(denied)?;
    let origins = &project.origins;
    let keys: Arc<KeyLookup> = Arc::new({
        let project = project.clone();
        move |kid: &str| project.keys.get(kid).cloned()
    });
    turmeric_token::verify(
        token,
        &*keys,
        chrono::Utc::now().timestamp(),
        origin.and_then(|o| o.to_str().ok()),
    )
    .map_err(|error| match error {
        turmeric_token::TokenError::Malformed
        | turmeric_token::TokenError::UnknownKid
        | turmeric_token::TokenError::BadSignature => denied(),
        other => Box::new(reject(state, origins, origin, Rejection::Token(other))),
    })?;
    Ok(Resolved {
        project_id: project.id,
        project: ProjectIdentity {
            project_id: claims.project,
            allowed_origins: project.origins.clone(),
        },
        keys,
    })
}

async fn ingest(
    State(state): State<AppState>,
    Query(query): Query<IngestQuery>,
    request: Request,
) -> Response {
    let started = Instant::now();
    let response = match project_state(
        &state,
        &query,
        request.headers().get(header::ORIGIN).cloned(),
    )
    .await
    {
        Ok(resolved) => ingest_inner(&state, &resolved, &query, request).await,
        Err(response) => *response,
    };
    state.metrics.record_ingest_request(started.elapsed());
    response
}

async fn ingest_inner(
    state: &AppState,
    resolved: &Resolved,
    query: &IngestQuery,
    request: Request,
) -> Response {
    let origin = request.headers().get(header::ORIGIN).cloned();
    let origins = &resolved.project.allowed_origins;
    let user_agent = header_text(&request, header::USER_AGENT);
    let country = header_text_named(&request, "cf-ipcountry");
    let received_at = chrono::Utc::now();
    let gzipped = query.c.as_deref() == Some("gzip");

    let body = match read_body(request.into_body(), state).await {
        Ok(bytes) => bytes,
        Err(status) => return finish(state, origins, origin.as_ref(), status),
    };

    let token = query.t.as_deref().unwrap_or_default();
    let origin_text = origin
        .as_ref()
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let facts = RequestFacts {
        user_agent: user_agent.as_deref(),
        country: country.as_deref(),
    };
    let request = pipeline::Request {
        token,
        origin: origin_text,
        body: &body,
        gzipped,
        facts,
        received_at,
    };
    if state.quota.is_some() {
        return admit(state, resolved, origins, origin.as_ref(), facts, request).await;
    }
    let batch = match pipeline::accept(&state.limits, &resolved.project, &*resolved.keys, request)
    {
        Ok(batch) => batch,
        Err(rejection) => return reject(state, origins, origin.as_ref(), rejection),
    };
    publish_without_quota(state, origins, origin.as_ref(), &batch).await
}

/// Quota path: authenticate, admit through the process adapter, publish
/// accepted channels, then emit warnings. No second reconciliation.
async fn admit(
    state: &AppState,
    resolved: &Resolved,
    origins: &[String],
    origin: Option<&HeaderValue>,
    facts: RequestFacts<'_>,
    request: pipeline::Request<'_>,
) -> Response {
    let received_at = request.received_at;
    let validated = match pipeline::validate(
        &state.limits,
        &resolved.project,
        &*resolved.keys,
        request,
    ) {
        Ok(validated) => validated,
        Err(rejection) => return reject(state, origins, origin, rejection),
    };
    let Some(adapter) = &state.quota else {
        return finish(state, origins, origin, StatusCode::SERVICE_UNAVAILABLE);
    };
    let Some(jetstream) = &state.jetstream else {
        tracing::warn!("ingest: no NATS connection");
        return finish(state, origins, origin, StatusCode::SERVICE_UNAVAILABLE);
    };
    let prepared = match adapter
        .prepare(
            resolved.project_id,
            validated,
            facts,
            received_at,
            state.max_payload,
        )
        .await
    {
        Ok(prepared) => prepared,
        Err(error) => {
            let message = error.to_string();
            if message == "payload_too_large" {
                return reject(state, origins, origin, Rejection::PayloadTooLarge);
            }
            tracing::warn!(error = %message, "ingest: quota admission failed");
            return finish(state, origins, origin, StatusCode::SERVICE_UNAVAILABLE);
        }
    };
    let accepted = prepared.decision() == crate::quota::Decision::Accepted;
    if accepted {
        let started = Instant::now();
        if let Err(error) = adapter
            .publish(
                resolved.project_id,
                &prepared,
                jetstream,
                state.max_payload,
            )
            .await
        {
            // The adapter already marked every submitted channel Ambiguous and
            // left later channels unattempted. A 503 retries them; it must not
            // mark those later channels DefiniteFailure or the retained
            // acceptance could never be published.
            state
                .metrics
                .record_nats_publish("publish", started.elapsed());
            tracing::warn!(error = %error, "ingest: quota publication failed");
            return finish(state, origins, origin, StatusCode::SERVICE_UNAVAILABLE);
        }
        state
            .metrics
            .record_nats_publish("publish", started.elapsed());
        let events = u64::try_from(prepared.channels().events.events.len()).unwrap_or(u64::MAX);
        state.metrics.record_batch_accepted(events);
    }
    let warnings = warning_records(&prepared);
    if warnings.is_empty() {
        return finish(state, origins, origin, StatusCode::OK);
    }
    crate::warnings::respond(state, origins, origin, &warnings, !accepted).await
}

fn warning_records(
    prepared: &crate::batch_quota::Prepared,
) -> Vec<turmeric_protocol::warnings::IngestionWarning> {
    let Ok(batch_id) = uuid::Uuid::parse_str(prepared.batch_id()) else {
        return Vec::new();
    };
    prepared
        .reasons()
        .iter()
        .map(|reason| {
            crate::warnings::decision(
                prepared.channels().project_id.clone(),
                batch_id,
                prepared.received_at(),
                *reason,
            )
        })
        .collect()
}

/// Pre-quota publisher kept for tests that construct `AppState` without an
/// adapter. Production serve always sets `quota`.
async fn publish_without_quota(
    state: &AppState,
    origins: &[String],
    origin: Option<&HeaderValue>,
    batch: &crate::normalize::Channels,
) -> Response {
    let messages = match pipeline::outbound(batch, state.max_payload) {
        Ok(messages) => messages,
        Err(rejection) => return reject(state, origins, origin, rejection),
    };
    let events = u64::try_from(batch.events.events.len()).unwrap_or(u64::MAX);
    let Some(jetstream) = &state.jetstream else {
        tracing::warn!("ingest: no NATS connection");
        return finish(state, origins, origin, StatusCode::SERVICE_UNAVAILABLE);
    };
    let submit_started = Instant::now();
    let channel_count = messages.len();
    let mut pending = Vec::with_capacity(channel_count);
    for message in messages {
        let mut headers = HeaderMap::new();
        headers.insert(NATS_MESSAGE_ID, message.msg_id.as_str());
        let subject = ingest_subject(&batch.project_id, message.kind);
        match jetstream
            .publish_with_headers(subject, headers, Bytes::from(message.payload))
            .await
        {
            Ok(ack) => pending.push(ack),
            Err(err) => {
                state
                    .metrics
                    .record_nats_publish("submit", submit_started.elapsed());
                tracing::warn!(error = %err, "ingest: NATS publish failed");
                return finish(state, origins, origin, StatusCode::SERVICE_UNAVAILABLE);
            }
        }
    }
    state
        .metrics
        .record_nats_publish("submit", submit_started.elapsed());
    let puback_started = Instant::now();
    for ack in pending {
        if let Err(err) = ack.await {
            state
                .metrics
                .record_nats_publish("puback", puback_started.elapsed());
            tracing::warn!(error = %err, "ingest: NATS PubAck failed");
            return finish(state, origins, origin, StatusCode::SERVICE_UNAVAILABLE);
        }
    }
    state
        .metrics
        .record_nats_publish("puback", puback_started.elapsed());
    state.metrics.record_batch_accepted(events);
    tracing::debug!(events, channels = channel_count, "ingest: batch accepted");
    finish(state, origins, origin, StatusCode::OK)
}

async fn replay_chunk(
    State(state): State<AppState>,
    Query(query): Query<IngestQuery>,
    request: Request,
) -> Response {
    let started = Instant::now();
    let response = match project_state(
        &state,
        &query,
        request.headers().get(header::ORIGIN).cloned(),
    )
    .await
    {
        Ok(resolved) => replay_inner(&state, &resolved, &query, request).await,
        Err(response) => *response,
    };
    state.metrics.record_ingest_request(started.elapsed());
    response
}

async fn replay_inner(
    state: &AppState,
    resolved: &Resolved,
    query: &IngestQuery,
    request: Request,
) -> Response {
    let origin = request.headers().get(header::ORIGIN).cloned();
    let origins = &resolved.project.allowed_origins;
    let received_at = chrono::Utc::now();
    let gzipped = query.c.as_deref() == Some("gzip");
    let cap = state
        .replay
        .as_ref()
        .map_or(state.max_raw_bytes, |r| r.limits.max_raw_bytes);
    let body = match read_body_capped(request.into_body(), cap, state.body_timeout).await {
        Ok(bytes) => bytes,
        Err(status) => return finish(state, origins, origin.as_ref(), status),
    };
    let (Some(objects), Some(replay)) = (&state.objects, &state.replay) else {
        tracing::warn!("ingest: replay is not configured");
        return finish(
            state,
            origins,
            origin.as_ref(),
            StatusCode::SERVICE_UNAVAILABLE,
        );
    };
    let token = query.t.as_deref().unwrap_or_default();
    let origin_text = origin
        .as_ref()
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let chunk = match crate::replay::accept(
        &state.limits,
        &resolved.project,
        &replay.limits,
        &*resolved.keys,
        crate::replay::ChunkRequest {
            token,
            origin: origin_text,
            body: &body,
            gzipped,
            received_at,
        },
    ) {
        Ok(chunk) => chunk,
        Err(rejection) => return reject_chunk(state, origins, origin.as_ref(), rejection),
    };
    let session = match turmeric_store::replay::open_session(
        objects,
        &chunk.project_id,
        &chunk.session_id,
        &replay.active,
        &replay.lookup,
    )
    .await
    {
        Ok(session) => session,
        Err(error) => {
            tracing::warn!(error = %error, "ingest: replay session key failed");
            return finish(
                state,
                origins,
                origin.as_ref(),
                StatusCode::SERVICE_UNAVAILABLE,
            );
        }
    };
    let session = match crate::replay::session_open(session) {
        Ok(session) => session,
        Err(rejection) => return reject_chunk(state, origins, origin.as_ref(), rejection),
    };
    let turmeric_store::replay::SessionKey::Open { dek, key_ref } = session else {
        return finish(
            state,
            origins,
            origin.as_ref(),
            StatusCode::INTERNAL_SERVER_ERROR,
        );
    };
    let object_key = match turmeric_objects::keys::replay_key(
        &chunk.project_id,
        &chunk.session_id,
        &crate::replay::chunk_name(&chunk),
    ) {
        Ok(key) => key,
        Err(error) => {
            tracing::warn!(error = %error, "ingest: replay object key rejected");
            return reject_chunk(
                state,
                origins,
                origin.as_ref(),
                crate::replay::ChunkRejection::Malformed,
            );
        }
    };
    let stored = match crate::replay_quota::store_chunk(objects, &chunk, &object_key, &dek).await {
        Ok(stored) => stored,
        Err(error) => {
            tracing::warn!(error = %error, "ingest: replay store failed");
            return finish(
                state,
                origins,
                origin.as_ref(),
                StatusCode::SERVICE_UNAVAILABLE,
            );
        }
    };
    // Count durable storage even when index publication subsequently fails.
    state.metrics.record_replay_chunk(
        if stored.chunk_written {
            chunk.raw_bytes
        } else {
            0
        },
        stored.written,
        stored.deduped,
    );
    let message = crate::replay::index_message(
        &chunk,
        &object_key,
        &key_ref,
        stored.bytes,
        stored.accounted,
    );
    let payload = match serde_json::to_vec(&message) {
        Ok(payload) => payload,
        Err(error) => {
            tracing::warn!(error = %error, "ingest: replay index failed to serialize");
            return finish(
                state,
                origins,
                origin.as_ref(),
                StatusCode::INTERNAL_SERVER_ERROR,
            );
        }
    };
    if payload.len() > state.max_payload {
        return reject_chunk(
            state,
            origins,
            origin.as_ref(),
            crate::replay::ChunkRejection::Batch(Rejection::PayloadTooLarge),
        );
    }
    let Some(jetstream) = &state.jetstream else {
        tracing::warn!("ingest: no NATS connection");
        return finish(
            state,
            origins,
            origin.as_ref(),
            StatusCode::SERVICE_UNAVAILABLE,
        );
    };
    let mut headers = async_nats::header::HeaderMap::new();
    headers.insert(NATS_MESSAGE_ID, chunk.chunk_id.to_string().as_str());
    let subject = ingest_subject(
        &chunk.project_id,
        turmeric_protocol::SubjectKind::ReplayIndex,
    );
    let submit_started = Instant::now();
    let pending = match jetstream
        .publish_with_headers(subject, headers, Bytes::from(payload))
        .await
    {
        Ok(pending) => pending,
        Err(error) => {
            state
                .metrics
                .record_nats_publish("submit", submit_started.elapsed());
            tracing::warn!(error = %error, "ingest: replay index publish failed");
            return finish(
                state,
                origins,
                origin.as_ref(),
                StatusCode::SERVICE_UNAVAILABLE,
            );
        }
    };
    state
        .metrics
        .record_nats_publish("submit", submit_started.elapsed());
    let puback_started = Instant::now();
    if let Err(error) = pending.await {
        state
            .metrics
            .record_nats_publish("puback", puback_started.elapsed());
        tracing::warn!(error = %error, "ingest: replay index PubAck failed");
        return finish(
            state,
            origins,
            origin.as_ref(),
            StatusCode::SERVICE_UNAVAILABLE,
        );
    }
    state
        .metrics
        .record_nats_publish("puback", puback_started.elapsed());
    tracing::debug!(seq = chunk.seq, "ingest: replay chunk accepted");
    finish(state, origins, origin.as_ref(), StatusCode::OK)
}

fn reject_chunk(
    state: &AppState,
    origins: &[String],
    origin: Option<&HeaderValue>,
    rejection: crate::replay::ChunkRejection,
) -> Response {
    state.metrics.record_batch_rejected(rejection.error_key());
    tracing::debug!(
        reason = rejection.error_key(),
        status = rejection.status(),
        "ingest: replay chunk rejected"
    );
    let status = StatusCode::from_u16(rejection.status()).unwrap_or(StatusCode::BAD_REQUEST);
    let mut response = (
        status,
        axum::Json(json!({ "error": rejection.error_key() })),
    )
        .into_response();
    allow_origin(origins, origin, &mut response);
    response
}

/// Reads the body under the raw cap and the body timeout. A body that exceeds
/// the cap is 413; one that stalls is 408; any other read failure is 400.
async fn read_body(body: Body, state: &AppState) -> Result<Bytes, StatusCode> {
    read_body_capped(body, state.max_raw_bytes, state.body_timeout).await
}

async fn read_body_capped(body: Body, cap: usize, timeout: Duration) -> Result<Bytes, StatusCode> {
    let read = axum::body::to_bytes(body, cap);
    match tokio::time::timeout(timeout, read).await {
        Err(_) => Err(StatusCode::REQUEST_TIMEOUT),
        Ok(Ok(bytes)) => Ok(bytes),
        Ok(Err(err)) if is_length_limit(&err) => Err(StatusCode::PAYLOAD_TOO_LARGE),
        Ok(Err(_)) => Err(StatusCode::BAD_REQUEST),
    }
}

fn is_length_limit(err: &axum::Error) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(err);
    while let Some(current) = source {
        if current.is::<LengthLimitError>() {
            return true;
        }
        source = current.source();
    }
    false
}

fn reject(
    state: &AppState,
    origins: &[String],
    origin: Option<&HeaderValue>,
    rejection: Rejection,
) -> Response {
    state.metrics.record_batch_rejected(rejection.error_key());
    tracing::debug!(
        reason = rejection.error_key(),
        status = rejection.status(),
        "ingest: batch rejected"
    );
    let status = StatusCode::from_u16(rejection.status()).unwrap_or(StatusCode::BAD_REQUEST);
    let mut response = (
        status,
        axum::Json(json!({ "error": rejection.error_key() })),
    )
        .into_response();
    allow_origin(origins, origin, &mut response);
    response
}

pub(crate) fn finish(
    state: &AppState,
    origins: &[String],
    origin: Option<&HeaderValue>,
    status: StatusCode,
) -> Response {
    // Body-read failures never reach `reject`, but they are rejections: the
    // SDK sees the same `error` key, so the reason counter has to see it too.
    // Post-accept failures (unavailable, internal) are not rejections.
    let (body, reason) = match status {
        StatusCode::OK => (json!({ "ok": true }), None),
        StatusCode::REQUEST_TIMEOUT => (json!({ "error": "body_timeout" }), Some("body_timeout")),
        StatusCode::PAYLOAD_TOO_LARGE => {
            (json!({ "error": "body_too_large" }), Some("body_too_large"))
        }
        StatusCode::BAD_REQUEST => (
            json!({ "error": "unreadable_body" }),
            Some("unreadable_body"),
        ),
        StatusCode::SERVICE_UNAVAILABLE => (json!({ "error": "unavailable" }), None),
        _ => (json!({ "error": "internal" }), None),
    };
    if let Some(reason) = reason {
        state.metrics.record_batch_rejected(reason);
    }
    let mut response = (status, axum::Json(body)).into_response();
    allow_origin(origins, origin, &mut response);
    response
}

/// Every response to an allowed origin carries `Access-Control-Allow-Origin`,
/// 4xx and 5xx included. Without it a cross-origin `fetch` sees a network
/// error instead of the status, and the SDK retries a rejected batch forever.
pub(crate) fn allow_origin(
    origins: &[String],
    origin: Option<&HeaderValue>,
    response: &mut Response,
) {
    let Some(origin) = origin else { return };
    let Ok(text) = origin.to_str() else { return };
    if origins.iter().any(|allowed| allowed == text) {
        response
            .headers_mut()
            .insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
    }
}

fn header_text(request: &Request, name: header::HeaderName) -> Option<String> {
    request
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

fn header_text_named(request: &Request, name: &str) -> Option<String> {
    request
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use tower::ServiceExt;

    const ORIGIN: &str = "http://127.0.0.1:4173";
    const KEY: &[u8] = &[7u8; 32];
    static PROJECT: std::sync::OnceLock<String> = std::sync::OnceLock::new();

    fn token() -> String {
        let now = chrono::Utc::now().timestamp();
        let project = PROJECT.get().expect("project fixture initialized").clone();
        turmeric_token::mint(
            &turmeric_token::Claims {
                kid: "k1".into(),
                project,
                origin: ORIGIN.into(),
                session_id: "s1".into(),
                user: None,
                iat: now,
                exp: now + 3600,
            },
            KEY,
        )
    }

    async fn state() -> Option<AppState> {
        let url = match std::env::var("TURMERIC_NATS_URL") {
            Ok(url) => url,
            Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
                panic!("TURMERIC_NATS_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
            }
            Err(_) => return None,
        };
        let client = async_nats::connect(url).await.expect("connects to NATS");
        let max_payload = client.server_info().max_payload;
        static PROJECTS: tokio::sync::OnceCell<
            Option<(Arc<turmeric_control::ProjectCache>, String)>,
        > = tokio::sync::OnceCell::const_new();
        let (projects, project) = PROJECTS
            .get_or_init(|| crate::test_support::projects(ORIGIN, KEY))
            .await
            .clone()?;
        let _ = PROJECT.set(project);
        Some(AppState {
            limits: Arc::new(Limits {
                max_raw_bytes: 524_288,
                max_decompressed_bytes: 4_194_304,
                max_events_per_batch: 500,
                max_json_depth: 32,
            }),
            projects,
            jetstream: Some(async_nats::jetstream::new(client)),
            body_timeout: Duration::from_secs(10),
            max_raw_bytes: 524_288,
            max_payload,
            metrics: Metrics::in_memory(),
            objects: None,
            replay: None,
            quota: None,
        })
    }

    fn post_with(origin: Option<&str>, body: &str, token: &str) -> HttpRequest<Body> {
        let mut builder = HttpRequest::builder()
            .method("POST")
            .uri(format!("/_turmeric/e?t={token}"))
            .header("content-type", "text/plain");
        if let Some(origin) = origin {
            builder = builder.header("origin", origin);
        }
        builder
            .body(Body::from(body.to_owned()))
            .expect("request builds")
    }

    #[tokio::test]
    async fn an_unauthenticated_401_grants_no_origin() {
        let Some(state) = state().await else {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            return;
        };
        let app = router(state);
        let response = app
            .oneshot(post_with(Some(ORIGIN), "{}", "not-a-token"))
            .await
            .expect("responds");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert!(
            response
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
    }

    #[tokio::test]
    async fn the_read_stops_at_the_raw_cap_before_the_pipeline_runs() {
        let Some(state) = state().await else {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            return;
        };
        let oversized = Body::from("x".repeat(state.max_raw_bytes + 1));
        let outcome = read_body(oversized, &state).await;
        assert_eq!(outcome, Err(StatusCode::PAYLOAD_TOO_LARGE));
    }

    #[tokio::test]
    async fn a_body_over_the_raw_cap_is_413_with_allow_origin() {
        let Some(state) = state().await else {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            return;
        };
        let cap = state.max_raw_bytes;
        let app = router(state);
        let oversized = "x".repeat(cap + 1);
        let response = app
            .oneshot(post_with(Some(ORIGIN), &oversized, &token()))
            .await
            .expect("responds");
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
            Some(&HeaderValue::from_static(ORIGIN)),
        );
    }

    #[tokio::test]
    async fn health_is_200() {
        let Some(state) = state().await else {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            return;
        };
        let request = HttpRequest::builder()
            .method("GET")
            .uri("/healthz")
            .body(Body::empty())
            .expect("request builds");
        let response = router(state).oneshot(request).await.expect("responds");
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn preflight_from_an_allowed_origin_is_204_with_allow_origin() {
        let Some(state) = state().await else {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            return;
        };
        let request = HttpRequest::builder()
            .method("OPTIONS")
            .uri(format!("/_turmeric/e?t={}", token()))
            .header("origin", ORIGIN)
            .body(Body::empty())
            .expect("request builds");
        let response = router(state).oneshot(request).await.expect("responds");
        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            response.headers().get(header::ACCESS_CONTROL_ALLOW_ORIGIN),
            Some(&HeaderValue::from_static(ORIGIN)),
        );
    }

    #[tokio::test]
    async fn preflight_from_a_disallowed_origin_grants_no_allow_origin() {
        let Some(state) = state().await else {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            return;
        };
        let request = HttpRequest::builder()
            .method("OPTIONS")
            .uri(format!("/_turmeric/e?t={}", token()))
            .header("origin", "https://evil.test")
            .body(Body::empty())
            .expect("request builds");
        let response = router(state).oneshot(request).await.expect("responds");
        assert!(
            response
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_missing_token_is_401_without_trusting_the_origin() {
        let Some(state) = state().await else {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            return;
        };
        let app = router(state);
        let request = HttpRequest::builder()
            .method("POST")
            .uri("/_turmeric/e")
            .header("origin", "https://evil.test")
            .body(Body::from("{}"))
            .expect("request builds");
        let response = app.oneshot(request).await.expect("responds");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn a_rejected_request_records_the_rejection_reason_and_latency() {
        let Some(mut state) = state().await else {
            return;
        };
        let metrics = Metrics::in_memory();
        state.metrics = metrics.clone();
        state.jetstream = None;
        let app = router(state);
        let response = app
            .oneshot(post_with(Some(ORIGIN), "{}", "not-a-token"))
            .await
            .expect("responds");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        let snapshot = metrics.snapshot();
        assert_eq!(
            snapshot.counter(
                "turmeric.ingest.batches_rejected",
                &[("reason", "bad_signature")]
            ),
            1
        );
        assert_eq!(snapshot.counter("turmeric.ingest.batches_accepted", &[]), 0);
        assert_eq!(
            snapshot
                .histogram("turmeric.ingest.request_duration", &[])
                .0,
            1
        );
    }

    async fn metrics_state(
        max_raw_bytes: usize,
        body_timeout: Duration,
    ) -> Option<(AppState, Metrics)> {
        let mut state = state().await?;
        state.max_raw_bytes = max_raw_bytes;
        state.body_timeout = body_timeout;
        state.jetstream = None;
        let metrics = state.metrics.clone();
        Some((state, metrics))
    }

    #[tokio::test]
    async fn a_body_the_reader_refuses_records_the_rejection_reason() {
        let Some((state, metrics)) = metrics_state(1, Duration::from_secs(10)).await else {
            return;
        };
        let response = router(state)
            .oneshot(post_with(Some(ORIGIN), "xx", &token()))
            .await
            .expect("responds");
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            metrics.snapshot().counter(
                "turmeric.ingest.batches_rejected",
                &[("reason", "body_too_large")]
            ),
            1
        );

        let Some((state, metrics)) = metrics_state(524_288, Duration::from_secs(10)).await else {
            return;
        };
        let broken = futures_util::stream::once(async {
            Err::<&str, std::io::Error>(std::io::Error::other("closed"))
        });
        let request = HttpRequest::builder()
            .method("POST")
            .uri(format!("/_turmeric/e?t={}", token()))
            .header("origin", ORIGIN)
            .body(Body::from_stream(broken))
            .expect("request builds");
        let response = router(state).oneshot(request).await.expect("responds");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            metrics.snapshot().counter(
                "turmeric.ingest.batches_rejected",
                &[("reason", "unreadable_body")]
            ),
            1
        );

        let Some((state, metrics)) = metrics_state(524_288, Duration::from_millis(20)).await else {
            return;
        };
        let stalled = futures_util::stream::pending::<Result<&str, std::io::Error>>();
        let request = HttpRequest::builder()
            .method("POST")
            .uri(format!("/_turmeric/e?t={}", token()))
            .header("origin", ORIGIN)
            .body(Body::from_stream(stalled))
            .expect("request builds");
        let response = router(state).oneshot(request).await.expect("responds");
        assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
        assert_eq!(
            metrics.snapshot().counter(
                "turmeric.ingest.batches_rejected",
                &[("reason", "body_timeout")]
            ),
            1
        );
    }

    #[tokio::test]
    async fn a_403_for_a_disallowed_origin_carries_no_allow_origin() {
        let Some(state) = state().await else {
            eprintln!("skipping: TURMERIC_NATS_URL not set");
            return;
        };
        let app = router(state);
        let response = app
            .oneshot(post_with(Some("https://evil.test"), "{}", &token()))
            .await
            .expect("responds");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert!(
            response
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
    }
}
