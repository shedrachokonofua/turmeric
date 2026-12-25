//! The HTTP surface: `POST /_turmeric/e`, its CORS preflight, and the health
//! check. A handler does I/O and maps outcomes to responses; every acceptance
//! rule lives in [`crate::pipeline`].

use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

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
use turmeric_telemetry::Metrics;

use crate::normalize::RequestFacts;
use crate::pipeline::{self, KeyLookup, Limits, ProjectIdentity, Rejection};
use crate::sdk_asset;

/// Diagnostic timing for the runtime budget: one log line per accepted batch.
/// The environment gate keeps production logs unchanged.
static TIMING_ENABLED: LazyLock<bool> =
    LazyLock::new(|| std::env::var_os("TURMERIC_INGEST_TIMING").is_some());

/// When enabled, `turmeric-ingest` trusts `X-Edge-Received-At` (clamped to
/// `[now - 14d, now + 60s]`) so buffered batches from `aether-edge-telemetry`
/// verify against their edge acceptance timestamp without relaxing `tmt1` MAC,
/// `project`, `session_id`, or `origin` checks. Enable ONLY when ingress to
/// `turmeric-ingest:8081` is restricted to the puller ServiceAccount via Istio
/// Ambient mTLS `AuthorizationPolicy` and `CiliumNetworkPolicy`.
const MAX_EDGE_BUFFER_AGE_SECS: i64 = 14 * 86_400;
const EDGE_CLOCK_SKEW_SECS: i64 = 60;
const EDGE_RECEIVED_AT_HEADER: &str = "x-edge-received-at";

fn trust_edge_received_at_enabled() -> bool {
    matches!(
        std::env::var("TURMERIC_TRUST_EDGE_RECEIVED_AT").as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE") | Ok("yes")
    )
}

fn parse_edge_received_at(
    headers: &axum::http::HeaderMap,
    now_unix: i64,
    trust_header: bool,
) -> chrono::DateTime<chrono::Utc> {
    if trust_header
        && let Some(raw) = headers
            .get(EDGE_RECEIVED_AT_HEADER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<i64>().ok())
        && raw <= now_unix + EDGE_CLOCK_SKEW_SECS
        && now_unix - raw <= MAX_EDGE_BUFFER_AGE_SECS
        && let Some(dt) = chrono::DateTime::from_timestamp(raw, 0)
    {
        return dt;
    }
    chrono::DateTime::from_timestamp(now_unix, 0).unwrap_or_else(chrono::Utc::now)
}

pub use crate::sdk_asset::{SdkAsset, asset_response};

/// One ingest process runs at most this many batch request lifecycles at
/// once. The bound is part of the route's contract, not deployment
/// configuration; see the spec's ingest section.
pub const MAX_IN_FLIGHT_BATCHES: usize = 8;

/// The process-shared `POST /_turmeric/e` admission gate. Acquiring is
/// immediate: a request that finds no permit is shed before its body is
/// polled, so no body waits in a queue. The owned permit is held until the
/// request's body, validated payload, publication and warnings are done, or
/// the request future is dropped.
#[derive(Clone)]
pub struct BatchGate {
    permits: Arc<tokio::sync::Semaphore>,
}

impl BatchGate {
    pub fn new() -> Self {
        Self {
            permits: Arc::new(tokio::sync::Semaphore::new(MAX_IN_FLIGHT_BATCHES)),
        }
    }

    fn try_acquire(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        Arc::clone(&self.permits).try_acquire_owned().ok()
    }
}

impl Default for BatchGate {
    fn default() -> Self {
        Self::new()
    }
}

/// Shared by every request: the project cache, the caps, and the connection
/// that publishes accepted batches.
#[derive(Clone)]
pub struct AppState {
    pub limits: Arc<Limits>,
    /// The required control-plane cache. Every request authenticates against a
    /// project resolved here; there is no deployment-configured fallback.
    pub projects: Arc<turmeric_control::ProjectCache>,
    /// The process-wide JetStream connection accepted batches are published
    /// to. The role does not start the HTTP server until it has one.
    pub jetstream: async_nats::jetstream::Context,
    pub body_timeout: Duration,
    pub max_raw_bytes: usize,
    /// The server's `max_payload`, read once after connecting. Reading it per
    /// request would couple every request to the live client.
    pub max_payload: usize,
    /// Ingest/NATS metrics (spec §18). Injected so tests record into a
    /// fresh in-memory handle instead of the process-global one.
    pub metrics: Metrics,
    /// Object storage for chunks, assets and wrapped DEKs. `None` when the
    /// role has none; the chunk route then answers 503.
    pub objects: Option<turmeric_objects::Storage>,
    /// Project KEKs and the replay caps. `None` when no KEK is configured.
    pub replay: Option<ReplayState>,
    /// Process-scoped batch admission. Every deployment installs the one
    /// evaluator shared by the process.
    pub quota: Arc<crate::batch_quota::Adapter>,
    /// Replay admission on that same evaluator.
    pub replay_quota: Arc<crate::replay_quota::Adapter>,
    /// The stream that answers whether a pre-scoping message id already holds
    /// data, so a duplicate acknowledgement can be distinguished from another
    /// project reusing the id. Production always installs it; only tests that
    /// never touch the batch route leave it `None`, which publishes under the
    /// scoped id directly.
    pub legacy_probe: Arc<Mutex<Option<async_nats::jetstream::stream::Stream>>>,
    /// Process-wide lifecycle bound for the batch route. Replay does not
    /// take this permit.
    pub batch_gate: BatchGate,
}

/// What the chunk route needs beyond the batch route: the caps, the active KEK
/// and a lookup for every KEK that may have wrapped an existing session DEK.
#[derive(Clone)]
pub struct ReplayState {
    pub limits: crate::replay::ReplayLimits,
    pub active: turmeric_protocol::replay_crypto::Kek,
    pub lookup: turmeric_protocol::replay::KekLookup,
}

#[derive(Deserialize)]
struct IngestQuery {
    t: Option<String>,
    c: Option<String>,
}

pub fn router(state: AppState) -> Router {
    let traced = Router::new()
        .route("/_turmeric/e", post(ingest).options(preflight))
        .route("/_turmeric/r", post(replay_chunk).options(preflight))
        .merge(asset_router())
        .route_layer(otel_kit_axum::trace_layer());
    Router::new()
        .merge(traced)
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
    let now_unix = chrono::Utc::now().timestamp();
    let state = match project_state(
        &state,
        &query,
        request.headers().get(header::ORIGIN).cloned(),
        now_unix,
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
    verify_at_unix: i64,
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
        verify_at_unix,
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
    let received_at = parse_edge_received_at(
        request.headers(),
        chrono::Utc::now().timestamp(),
        trust_edge_received_at_enabled(),
    );
    let response = match project_state(
        &state,
        &query,
        request.headers().get(header::ORIGIN).cloned(),
        received_at.timestamp(),
    )
    .await
    {
        Ok(resolved) => ingest_inner(&state, &resolved, &query, request, received_at).await,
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
    received_at: chrono::DateTime<chrono::Utc>,
) -> Response {
    let origin = request.headers().get(header::ORIGIN).cloned();
    let origins = &resolved.project.allowed_origins;
    let user_agent = header_text(&request, header::USER_AGENT);
    let country = header_text_named(&request, "cf-ipcountry");
    let gzipped = query.c.as_deref() == Some("gzip");
    let token = query.t.as_deref().unwrap_or_default();
    let origin_text = origin
        .as_ref()
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    // The project allowlist is decided before the gate, so an origin the
    // project no longer serves is 403 even while the gate is full and never
    // holds a permit through a stalled body. Token and MAC errors already
    // returned from project_state, ahead of this decision.
    if let Err(rejection) = pipeline::authenticate(
        &resolved.project,
        &*resolved.keys,
        token,
        origin_text,
        received_at.timestamp(),
    ) {
        return reject(state, origins, origin.as_ref(), rejection);
    }
    // This permit covers the body read, the owned validated payload,
    // admission, publication and warning publication. Dropping the future on
    // cancellation drops the permit too.
    let Some(_lifecycle) = state.batch_gate.try_acquire() else {
        return finish(
            state,
            origins,
            origin.as_ref(),
            StatusCode::SERVICE_UNAVAILABLE,
        );
    };

    let body = match read_body(request.into_body(), state).await {
        Ok(bytes) => bytes,
        Err(status) => return finish(state, origins, origin.as_ref(), status),
    };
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
    admit(state, resolved, origins, origin.as_ref(), facts, request).await
}

/// Authenticate, admit through the process adapter, publish accepted
/// channels, then emit warnings. No second reconciliation.
async fn admit(
    state: &AppState,
    resolved: &Resolved,
    origins: &[String],
    origin: Option<&HeaderValue>,
    facts: RequestFacts<'_>,
    request: pipeline::Request<'_>,
) -> Response {
    let received_at = request.received_at;
    let validate_started = Instant::now();
    let validated =
        match pipeline::validate(&state.limits, &resolved.project, &*resolved.keys, request) {
            Ok(validated) => validated,
            Err(rejection) => return reject(state, origins, origin, rejection),
        };
    let validate_us = u64::try_from(validate_started.elapsed().as_micros()).unwrap_or(u64::MAX);
    let batch_id = uuid::Uuid::parse_str(&validated.batch.batch_id)
        .ok()
        .map(|id| id.to_string());
    let prepare_started = Instant::now();
    let adapter = &state.quota;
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
            return match classify_prepare_error(&message) {
                PrepareError::PayloadTooLarge => {
                    reject(state, origins, origin, Rejection::PayloadTooLarge)
                }
                PrepareError::Malformed => reject(state, origins, origin, Rejection::Malformed),
                PrepareError::Conflict => {
                    tracing::warn!(
                        project_id = %resolved.project_id,
                        batch_id = batch_id.as_deref().unwrap_or("invalid"),
                        "ingest: batch payload conflict"
                    );
                    finish(state, origins, origin, StatusCode::CONFLICT)
                }
                PrepareError::Unavailable => {
                    tracing::warn!(
                        project_id = %resolved.project_id,
                        batch_id = batch_id.as_deref().unwrap_or("invalid"),
                        error = %message,
                        "ingest: quota admission failed"
                    );
                    finish(state, origins, origin, StatusCode::SERVICE_UNAVAILABLE)
                }
            };
        }
    };
    let prepare_us = u64::try_from(prepare_started.elapsed().as_micros()).unwrap_or(u64::MAX);
    let accepted = prepared.decision() == crate::quota::Decision::Accepted;
    if accepted {
        let started = Instant::now();
        let legacy_probe = state
            .legacy_probe
            .lock()
            .expect("legacy probe lock")
            .clone();
        let published = adapter
            .publish(
                resolved.project_id,
                &prepared,
                &state.jetstream,
                state.max_payload,
                legacy_probe.as_ref(),
            )
            .await;
        let publish_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
        if let Err(error) = published {
            // A channel that must be published now and cannot fit the scoped
            // header is definitely unattempted: a retry cannot help the SDK,
            // so answer 413 instead of the 503 that would keep it retrying.
            let message = error.to_string();
            if message == "payload_too_large" {
                state
                    .metrics
                    .record_nats_publish("publish", started.elapsed());
                return reject(state, origins, origin, Rejection::PayloadTooLarge);
            }
            // The adapter already marked every submitted channel Ambiguous and
            // left later channels unattempted. A 503 retries them; it must not
            // mark those later channels DefiniteFailure or the retained
            // acceptance could never be published.
            state
                .metrics
                .record_nats_publish("publish", started.elapsed());
            tracing::warn!(error = %message, "ingest: quota publication failed");
            return finish(state, origins, origin, StatusCode::SERVICE_UNAVAILABLE);
        }
        state
            .metrics
            .record_nats_publish("publish", started.elapsed());
        // Every channel that could publish has its PubAck. A channel no probe
        // could prove stored is refused on its own: the request is not a
        // success for it, and a retry repeats this answer because the batch is
        // not marked published.
        if !prepared.refused().is_empty() {
            tracing::warn!(
                batch_id = %prepared.batch_id(),
                channels = ?prepared.refused(),
                "ingest: oversize channel refused after its batch published"
            );
            return reject(state, origins, origin, Rejection::PayloadTooLarge);
        }
        let events = u64::try_from(prepared.channels().events.events.len()).unwrap_or(u64::MAX);
        state.metrics.record_batch_accepted(events);
        if *TIMING_ENABLED {
            tracing::info!(
                event = "ingest.timing",
                batch_id = %prepared.batch_id(),
                validate_us,
                prepare_us,
                publish_us,
                "accepted ingest request timing"
            );
        }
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
    // Normalization proved the batch id is a UUID, so a rejected or degraded
    // batch can never lose its warnings to an unparseable id.
    prepared
        .reasons()
        .iter()
        .map(|reason| {
            crate::warnings::decision(
                prepared.channels().project_id.clone(),
                prepared.batch_uuid(),
                prepared.received_at(),
                *reason,
            )
        })
        .collect()
}

async fn replay_chunk(
    State(state): State<AppState>,
    Query(query): Query<IngestQuery>,
    request: Request,
) -> Response {
    let started = Instant::now();
    let received_at = parse_edge_received_at(
        request.headers(),
        chrono::Utc::now().timestamp(),
        trust_edge_received_at_enabled(),
    );
    let response = match project_state(
        &state,
        &query,
        request.headers().get(header::ORIGIN).cloned(),
        received_at.timestamp(),
    )
    .await
    {
        Ok(resolved) => replay_inner(&state, &resolved, &query, request, received_at).await,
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
    received_at: chrono::DateTime<chrono::Utc>,
) -> Response {
    let origin = request.headers().get(header::ORIGIN).cloned();
    let origins = &resolved.project.allowed_origins;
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
    let adapter = &state.replay_quota;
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
    let prepared = match adapter.prepare(resolved.project_id, chunk, objects).await {
        Ok(prepared) => prepared,
        Err(error) => {
            tracing::warn!(error = %error, "ingest: replay admission failed");
            return finish(
                state,
                origins,
                origin.as_ref(),
                StatusCode::SERVICE_UNAVAILABLE,
            );
        }
    };
    let chunk = prepared.chunk().clone();
    if prepared.decision() != crate::quota::Decision::Accepted {
        let warnings = vec![crate::warnings::decision(
            chunk.project_id.clone(),
            chunk.chunk_id,
            chunk.received_at,
            turmeric_protocol::warnings::WarningReason::ReplayDisabled,
        )];
        return crate::warnings::respond(state, origins, origin.as_ref(), &warnings, true).await;
    }
    let stored = match adapter
        .store_and_publish(
            resolved.project_id,
            &prepared,
            &crate::replay_quota::ReplaySink {
                objects,
                active: &replay.active,
                lookup: &replay.lookup,
                js: &state.jetstream,
                max_payload: state.max_payload,
            },
        )
        .await
    {
        Ok(stored) => stored,
        Err(error) => {
            if let Some(proven) = error.downcast_ref::<crate::replay_quota::Proven>() {
                state.metrics.record_replay_chunk(
                    proven.stored.raw,
                    proven.stored.written,
                    proven.stored.deduped,
                );
            }
            let message = error.to_string();
            if message == "session shredded" {
                return reject_chunk(
                    state,
                    origins,
                    origin.as_ref(),
                    crate::replay::ChunkRejection::Shredded,
                );
            }
            if message == "replay index too large" {
                return reject_chunk(
                    state,
                    origins,
                    origin.as_ref(),
                    crate::replay::ChunkRejection::Batch(Rejection::PayloadTooLarge),
                );
            }
            tracing::warn!(error = %message, "ingest: replay store failed");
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
        .record_replay_chunk(stored.raw, stored.written, stored.deduped);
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

#[derive(Debug, PartialEq, Eq)]
enum PrepareError {
    PayloadTooLarge,
    Malformed,
    Conflict,
    Unavailable,
}

fn classify_prepare_error(message: &str) -> PrepareError {
    match message {
        "payload_too_large" => PrepareError::PayloadTooLarge,
        "malformed_batch" => PrepareError::Malformed,
        "batch payload conflict" => PrepareError::Conflict,
        _ => PrepareError::Unavailable,
    }
}

fn finish_body_and_reason(status: StatusCode) -> (serde_json::Value, Option<&'static str>) {
    match status {
        StatusCode::OK => (json!({ "ok": true }), None),
        StatusCode::REQUEST_TIMEOUT => (json!({ "error": "body_timeout" }), Some("body_timeout")),
        StatusCode::CONFLICT => (
            json!({ "error": "batch_payload_conflict" }),
            Some("batch_payload_conflict"),
        ),
        StatusCode::PAYLOAD_TOO_LARGE => {
            (json!({ "error": "body_too_large" }), Some("body_too_large"))
        }
        StatusCode::BAD_REQUEST => (
            json!({ "error": "unreadable_body" }),
            Some("unreadable_body"),
        ),
        StatusCode::SERVICE_UNAVAILABLE => (json!({ "error": "unavailable" }), None),
        _ => (json!({ "error": "internal" }), None),
    }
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
    let (body, reason) = finish_body_and_reason(status);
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

    /// The read stops at the cap even when the body arrives in one chunk, so
    /// the pipeline never sees bytes the route would refuse.
    #[tokio::test]
    async fn the_read_stops_at_the_raw_cap() {
        let oversized = Body::from("x".repeat(1025));
        let outcome = read_body_capped(oversized, 1024, Duration::from_secs(10)).await;
        assert_eq!(outcome, Err(StatusCode::PAYLOAD_TOO_LARGE));
    }

    #[test]
    fn edge_received_at_honors_bounded_header_only_when_trusted() {
        let now = 1_800_000_000_i64;
        let mut headers = axum::http::HeaderMap::new();
        let three_days_ago = now - 3 * 86_400;
        headers.insert(
            EDGE_RECEIVED_AT_HEADER,
            HeaderValue::from_str(&three_days_ago.to_string()).unwrap(),
        );
        // Untrusted mode always ignores the header.
        assert_eq!(
            parse_edge_received_at(&headers, now, false).timestamp(),
            now
        );
        // Trusted mode accepts valid buffered timestamps within 14 days.
        assert_eq!(
            parse_edge_received_at(&headers, now, true).timestamp(),
            three_days_ago
        );
        // Older than 14 days falls back to now.
        let too_old = now - MAX_EDGE_BUFFER_AGE_SECS - 1;
        headers.insert(
            EDGE_RECEIVED_AT_HEADER,
            HeaderValue::from_str(&too_old.to_string()).unwrap(),
        );
        assert_eq!(parse_edge_received_at(&headers, now, true).timestamp(), now);
        // Future beyond 60s skew falls back to now.
        let too_future = now + EDGE_CLOCK_SKEW_SECS + 1;
        headers.insert(
            EDGE_RECEIVED_AT_HEADER,
            HeaderValue::from_str(&too_future.to_string()).unwrap(),
        );
        assert_eq!(parse_edge_received_at(&headers, now, true).timestamp(), now);
        // Garbage header falls back to now.
        headers.insert(EDGE_RECEIVED_AT_HEADER, HeaderValue::from_static("nope"));
        assert_eq!(parse_edge_received_at(&headers, now, true).timestamp(), now);
    }

    #[test]
    fn batch_payload_conflict_maps_to_terminal_409() {
        assert_eq!(
            classify_prepare_error("batch payload conflict"),
            PrepareError::Conflict
        );
        assert_eq!(
            classify_prepare_error("payload_too_large"),
            PrepareError::PayloadTooLarge
        );
        assert_eq!(
            classify_prepare_error("malformed_batch"),
            PrepareError::Malformed
        );
        assert_eq!(
            classify_prepare_error("database offline"),
            PrepareError::Unavailable
        );
        assert_eq!(
            finish_body_and_reason(StatusCode::CONFLICT),
            (
                json!({ "error": "batch_payload_conflict" }),
                Some("batch_payload_conflict")
            )
        );
    }
}
