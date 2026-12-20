//! Database-authenticated read and control API, plus the embedded UI.

mod access;
pub mod agent;
pub mod assets;
pub mod control;
pub mod debug;
mod definitions;
pub mod edge;
pub mod erasure;
mod erasures_http;
pub mod events;
mod iac;
mod intelligence;
pub mod jwt;
pub mod mcp;
pub mod openapi;
mod queries;
pub mod query_cache;
pub mod replay;
mod replay_shred;
pub mod runner;
pub mod sourcemaps;
mod sql;
pub mod workspace_http;

use std::future::Future;
use std::net::SocketAddr;
use std::time::Instant;

use axum::{
    Router,
    extract::Request,
    http::{HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Redirect, Response},
    routing::get,
};
use serde_json::json;
use turmeric_telemetry::Metrics;

/// Shared database-backed request state.
#[derive(Clone)]
pub struct AppState {
    pub control: turmeric_control::Control,
    pub sdk: Option<(String, String)>,
    /// The writer/admin ClickHouse client. Usage reads and other operator
    /// queries use it. Project event, replay and insight reads do not: those
    /// go through [`Self::readers`] and fail closed when it is absent.
    pub clickhouse: clickhouse::Client,
    /// Project-reader clients built from aether's mounted manifest. `None`
    /// until that manifest is configured; a project query then fails closed
    /// instead of using [`Self::clickhouse`].
    pub readers: Option<turmeric_chaccess::ReaderFactory>,
    /// HTTP metrics (spec §18); injected so tests assert recordings from a
    /// fresh in-memory handle instead of the process-global one.
    pub metrics: Metrics,
    /// In-process query results. A hit never reads ClickHouse. Process-local:
    /// another API process uses the ClickHouse query cache instead.
    pub query_cache: query_cache::Cache,
    /// Object storage for replay chunks, assets and sourcemaps. `None` when
    /// this deployment stores no objects; object routes then answer 500.
    pub objects: Option<turmeric_objects::Storage>,
    /// Project KEKs that unwrap session DEKs. `None` when replay is off.
    /// Lookups run per request; unwrapped DEKs are not retained.
    pub kek_lookup: Option<turmeric_protocol::replay::KekLookup>,
    /// Core NATS client that publishes a shred notice to every ingest replica.
    /// `None` in tests that do not exercise replay deletion; production always
    /// connects, because the API role and the ingest role do not share a process.
    pub nats: Option<async_nats::Client>,
    /// Off-peak window for event deletes, minutes from UTC midnight,
    /// `erasure_end` exclusive. Replay keys are destroyed as soon as the
    /// request is leased, before this window. Defaults are 02:00 and 06:00;
    /// tests set a window that is already open.
    pub erasure_start: u16,
    pub erasure_end: u16,
    /// Optional OIDC / workload Bearer JWT verifier (Keycloak, Daimyo, etc.).
    pub agent_runtime: Option<std::sync::Arc<dyn agent::AgentRuntime>>,
    pub jwt_verifier: Option<std::sync::Arc<jwt::JwtVerifier>>,
}

impl AppState {
    /// Authenticates a `Bearer` token: verifies as an OIDC/workload JWT when
    /// it has 3 dot-separated segments and a [`jwt::JwtVerifier`] is configured,
    /// otherwise authenticates against the Postgres `api_tokens` table.
    pub async fn authenticate_bearer(
        &self,
        token: &str,
    ) -> Result<turmeric_control::Principal, Problem> {
        if jwt::looks_like_jwt(token) {
            if let Some(verifier) = &self.jwt_verifier {
                return verifier.verify(&self.control, token).await;
            }
            return Err(Problem::unauthorized());
        }
        self.control
            .authenticate(token)
            .await
            .map_err(|err| match err {
                turmeric_control::Error::Unauthorized => Problem::unauthorized(),
                _ => Problem::internal(),
            })
    }
    /// The trusted reader capability for one authenticated project.
    ///
    /// A platform token cannot carry an access-policy binding (decision 22),
    /// so it uses the explicit no-policy project path. Every other subject
    /// resolves its server-side effective context. A restricted context needs
    /// the ready descriptor [`turmeric_chaccess::restricted_descriptor`]
    /// returns; while unready, missing or stale, this fails closed with 503.
    /// No path falls back from a restricted context to the project reader or
    /// [`Self::clickhouse`].
    pub async fn read_capability(
        &self,
        project: &turmeric_control::Project,
        principal: &turmeric_control::Principal,
    ) -> Result<turmeric_chaccess::ReadCapability, Problem> {
        let Some(readers) = &self.readers else {
            tracing::error!("api: project-reader credentials are not configured");
            return Err(Problem::internal());
        };
        let scoped = principal
            .for_org(project.org_id)
            .ok_or_else(Problem::not_found)?;
        if scoped.actor.access_subject().is_none() {
            return readers
                .project_capability(&project.ch_project_id)
                .map_err(|error| {
                    tracing::error!(error = %error, "api: project-reader credential rejected");
                    Problem::internal()
                });
        }
        let access = match self
            .control
            .resolve_effective_access(&scoped, project.id)
            .await
        {
            Ok(access) => access,
            Err(turmeric_control::Error::AccessUnavailable(_)) => {
                tracing::warn!(
                    project_id = %project.id,
                    ch_project_id = %project.ch_project_id,
                    "api: effective access is temporarily unavailable"
                );
                return Err(Problem::restricted_reader_unavailable());
            }
            Err(error) => {
                tracing::error!(error = %error, "api: effective access resolution failed");
                return Err(Problem::internal());
            }
        };
        let descriptor = match &access.scope {
            turmeric_query::EffectiveScope::Unrestricted => None,
            turmeric_query::EffectiveScope::Restricted(_) => {
                match readers.published_descriptor(&project.ch_project_id, &access) {
                    Some(descriptor) => Some(descriptor),
                    None => {
                        tracing::warn!(
                            project_id = %project.id,
                            ch_project_id = %project.ch_project_id,
                            authority = %access.authority.id,
                            "api: restricted read surface is not published"
                        );
                        return Err(Problem::restricted_reader_unavailable());
                    }
                }
            }
        };
        let restricted = descriptor.is_some();
        readers
            .capability(project, &access, descriptor.as_ref())
            .map_err(|error| {
                tracing::error!(error = %error, "api: reader capability rejected");
                if restricted {
                    Problem::restricted_reader_unavailable()
                } else {
                    Problem::internal()
                }
            })
    }

    /// Re-verify an issued capability against the current mount and the
    /// principal's current effective access. Execution and result-delivery
    /// owners call it before executing and before delivering (spec §10), so an
    /// already-issued client cannot return rows across a later withdrawal,
    /// replacement or revocation.
    pub async fn revalidate_read(
        &self,
        project: &turmeric_control::Project,
        principal: &turmeric_control::Principal,
        reader: &turmeric_chaccess::ReadCapability,
    ) -> Result<(), Problem> {
        let scoped = principal
            .for_org(project.org_id)
            .ok_or_else(Problem::not_found)?;
        if scoped.actor.access_subject().is_none() {
            return reader.check_current().map_err(|error| {
                tracing::warn!(error = %error, "api: project read credential no longer current");
                Problem::read_credential_changed()
            });
        }
        let access = match self
            .control
            .resolve_effective_access(&scoped, project.id)
            .await
        {
            Ok(access) => access,
            Err(turmeric_control::Error::AccessUnavailable(_)) => {
                return Err(Problem::restricted_reader_unavailable());
            }
            Err(error) => {
                tracing::error!(error = %error, "api: revalidation access resolution failed");
                return Err(Problem::internal());
            }
        };
        reader.check(&access).map_err(|error| {
            tracing::warn!(error = %error, "api: read credential no longer current");
            Problem::read_credential_changed()
        })
    }

    /// The explicit no-policy project path for a call site that cannot name a
    /// principal. A restricted subject must use [`Self::read_capability`].
    pub fn project_reader(
        &self,
        ch_project_id: &str,
    ) -> Result<turmeric_chaccess::ReadCapability, Problem> {
        let Some(readers) = &self.readers else {
            tracing::error!("api: project-reader credentials are not configured");
            return Err(Problem::internal());
        };
        readers.project_capability(ch_project_id).map_err(|error| {
            tracing::error!(error = %error, "api: project-reader credential rejected");
            Problem::internal()
        })
    }
}

/// Everything the API role needs to start.
pub struct ServeSettings {
    pub listen: SocketAddr,
    pub control: turmeric_control::Control,
    pub sdk: Option<(String, String)>,
    pub clickhouse: clickhouse::Client,
    pub readers: Option<turmeric_chaccess::ReaderFactory>,
    pub objects: Option<turmeric_objects::Storage>,
    pub kek_lookup: Option<turmeric_protocol::replay::KekLookup>,
    /// NATS url from `[nats]`. Shred notices go here; ingest subscribes.
    pub nats_url: String,
    /// Client authentication parsed from the URL userinfo.
    pub nats_options: async_nats::ConnectOptions,
    /// Off-peak window for event deletes, minutes from UTC midnight,
    /// `erasure_end` exclusive. `None` uses 02:00–06:00.
    pub erasure_window: Option<(u16, u16)>,
    /// Trusted OIDC and workload JWT issuers (`[[api.jwt_issuers]]`).
    pub agent_runtime: agent::Config,
    pub jwt_issuers: Vec<jwt::JwtIssuerConfig>,
}

/// Binds `listen` and serves until `shutdown` resolves. The bind is the first
/// fallible step, so a port already in use surfaces here with its address.
pub async fn serve(
    settings: ServeSettings,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    use anyhow::Context as _;
    let listen = settings.listen;
    let nats = settings
        .nats_options
        .connect(&settings.nats_url)
        .await
        .with_context(|| format!("connecting to NATS at {}", settings.nats_url))?;
    let jwt_verifier = if settings.jwt_issuers.is_empty() {
        None
    } else {
        Some(std::sync::Arc::new(
            jwt::JwtVerifier::new(settings.jwt_issuers).context("initializing JWT verifier")?,
        ))
    };
    let state = AppState {
        control: settings.control.clone(),
        sdk: settings.sdk,
        clickhouse: settings.clickhouse.clone(),
        readers: settings.readers.clone(),
        metrics: turmeric_telemetry::metrics(),
        objects: settings.objects.clone(),
        query_cache: query_cache::Cache::new(),
        kek_lookup: settings.kek_lookup,
        nats: Some(nats.clone()),
        erasure_start: settings
            .erasure_window
            .map(|(start, _)| start)
            .unwrap_or(2 * 60),
        erasure_end: settings
            .erasure_window
            .map(|(_, end)| end)
            .unwrap_or(6 * 60),
        jwt_verifier,
        agent_runtime: Some(settings.agent_runtime.build()?),
    };
    let jobs = settings.readers.clone().map(|readers| {
        let runner = runner::Runner::new(
            settings.control.clone(),
            settings.clickhouse.clone(),
            readers,
            turmeric_telemetry::metrics(),
            format!("api-{}", listen),
            runner::DEFAULT_LEASE_TTL,
        )
        .with_cache(state.query_cache.clone());
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let handle = tokio::spawn(async move {
            runner
                .run(async move {
                    let _ = shutdown_rx.clone().changed().await;
                })
                .await;
        });
        (shutdown_tx, handle)
    });
    let erasures = erasure::Runner::new(
        settings.control,
        settings.clickhouse,
        settings.objects,
        Some(nats),
        format!("api-{}", listen),
        erasure::DEFAULT_LEASE_TTL,
    );
    let (erasure_tx, erasure_rx) = tokio::sync::watch::channel(false);
    let erasure_handle = tokio::spawn(async move {
        erasures
            .run(async move {
                let _ = erasure_rx.clone().changed().await;
            })
            .await;
    });
    let background = tokio::spawn(intelligence::background(state.clone()));
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .with_context(|| format!("binding {listen}"))?;
    let server = axum::serve(listener, router(state))
        .with_graceful_shutdown(shutdown)
        .await
        .context("serving the read API");
    if let Some((shutdown_tx, handle)) = jobs {
        let _ = shutdown_tx.send(true);
        let _ = handle.await;
    }
    background.abort();
    let _ = erasure_tx.send(true);
    let _ = erasure_handle.await;
    server
}
/// Builds the erasure runner the API role and the service test share.
pub fn erasure_runner(
    control: turmeric_control::Control,
    clickhouse: clickhouse::Client,
    objects: Option<turmeric_objects::Storage>,
    owner: impl Into<String>,
) -> erasure::Runner {
    erasure::Runner::new(
        control,
        clickhouse,
        objects,
        None,
        owner,
        erasure::DEFAULT_LEASE_TTL,
    )
}

pub fn router(state: AppState) -> Router {
    let api = Router::new()
        .route("/api/v1/events", get(events::list))
        .route("/api/v1/events/counts", get(events::counts))
        .route(
            "/api/v1/projects/{project}/sessions/{session_id}/replay",
            get(replay::stream).delete(replay::shred),
        )
        .route(
            "/api/v1/projects/{project}/sessions/{session_id}/replay/assets/{hash}",
            get(replay::asset),
        )
        .route(
            "/api/v1/projects/{project}/releases/{release}/sourcemaps",
            get(sourcemaps::list),
        )
        .route(
            "/api/v1/projects/{project}/releases/{release}/sourcemaps/{*path}",
            axum::routing::put(sourcemaps::put).delete(sourcemaps::delete),
        );
    let api = api
        .merge(sql::routes())
        .merge(debug::routes())
        .merge(mcp::routes())
        .merge(intelligence::routes())
        .merge(workspace_http::api_routes());
    let api = api
        .merge(control::routes())
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_bearer,
        ));
    let traced = Router::new()
        .merge(api)
        .merge(workspace_http::auth_routes())
        .route("/api/v1/edge/config", get(edge::config_route))
        .route("/api/v1/internal/edge/snapshot", get(edge::snapshot_route))
        .route("/api/v1/openapi.json", get(openapi::spec))
        .route("/", get(|| async { Redirect::permanent("/app/") }))
        .merge(assets::router())
        .route_layer(otel_kit_axum::trace_layer());
    Router::new()
        .merge(traced)
        .route("/healthz", get(healthz))
        .layer(middleware::from_fn_with_state(state.clone(), record_http))
        .with_state(state)
}

/// Records `turmeric.http.request_duration` per matched route template.
/// Unmatched paths record as `unmatched` so a scanner cannot mint labels.
async fn record_http(
    axum::extract::State(state): axum::extract::State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let route = request
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .map_or("unmatched", |matched| matched.as_str())
        .to_owned();
    let started = Instant::now();
    let response = next.run(request).await;
    state
        .metrics
        .record_http_request(&route, response.status().as_u16(), started.elapsed());
    response
}

async fn healthz() -> StatusCode {
    StatusCode::OK
}

/// Authenticate database API tokens, OIDC/workload Bearer JWTs, or OIDC
/// browser session cookies, and attach the verified principal.
async fn require_bearer(
    axum::extract::State(state): axum::extract::State<AppState>,
    mut request: Request,
    next: Next,
) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if let Some(token) = presented {
        return match state.authenticate_bearer(token).await {
            Ok(principal) => {
                if (principal.catalog_only || agent::investigator(&principal))
                    && request.uri().path() != "/mcp"
                {
                    return Problem::forbidden().into_response();
                }
                request.extensions_mut().insert(principal);
                next.run(request).await
            }
            Err(problem) => problem.into_response(),
        };
    }
    if let Some(cookie) = workspace_http::extract_session_cookie(request.headers()) {
        return match state.control.authenticate_oidc_cookie(&cookie).await {
            Ok(principal) => {
                request.extensions_mut().insert(principal);
                next.run(request).await
            }
            Err(turmeric_control::Error::Unauthorized) => Problem::unauthorized().into_response(),
            Err(_) => Problem::internal().into_response(),
        };
    }
    Problem::unauthorized().into_response()
}

/// The RFC 9457 `type` of a problem that has no more specific URI.
const ABOUT_BLANK: &str = "about:blank";

/// An RFC 9457 `application/problem+json` error response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    status: StatusCode,
    title: &'static str,
    detail: String,
    kind: &'static str,
}

impl Problem {
    pub fn new(status: StatusCode, title: &'static str, detail: impl Into<String>) -> Self {
        Self {
            status,
            title,
            detail: detail.into(),
            kind: ABOUT_BLANK,
        }
    }

    pub fn unauthorized() -> Self {
        Self::new(
            StatusCode::UNAUTHORIZED,
            "Unauthorized",
            "a valid bearer token is required",
        )
    }

    pub fn bad_request(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "Bad Request", detail)
    }

    pub fn forbidden() -> Self {
        Self::new(
            StatusCode::FORBIDDEN,
            "Forbidden",
            "the token is not valid for this project",
        )
    }

    pub fn not_found() -> Self {
        Self::not_found_detail("not found")
    }

    pub fn not_found_detail(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::NOT_FOUND, "Not Found", detail)
    }

    pub fn internal() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Internal Server Error",
            "the query failed",
        )
    }

    /// The operation's output structure cannot be produced under the current
    /// data-view restriction. The route fails closed instead of emitting a
    /// masked or structurally ambiguous result.
    pub fn restricted_operation() -> Self {
        Self::new(
            StatusCode::FORBIDDEN,
            "Forbidden",
            "the operation cannot be performed under the current data-view restriction",
        )
    }

    /// The route's own response cap, distinct from a ClickHouse profile limit.
    pub fn result_too_large(detail: impl Into<String>) -> Self {
        Self::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Query result too large",
            detail,
        )
    }

    pub fn too_many(detail: impl Into<String>) -> Self {
        Self::new(StatusCode::TOO_MANY_REQUESTS, "Too Many Requests", detail)
    }

    /// A restricted principal on a route that needs the native restricted
    /// read surface. Distinct from a control-plane outage.
    pub fn restricted_unavailable() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "Restricted SQL unavailable",
            "this deployment has no published restricted read surface",
        )
    }

    pub fn unavailable() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "Service Unavailable",
            "the control plane is unavailable",
        )
    }

    /// `If-Match` names a version the resource no longer has (spec §11).
    pub fn precondition_failed() -> Self {
        Self {
            status: StatusCode::PRECONDITION_FAILED,
            title: "Precondition Failed",
            detail: "the resource changed since it was read; read it again and retry with its current ETag".into(),
            kind: "urn:turmeric:problem:precondition-failed",
        }
    }

    /// Changing an existing resource requires `If-Match` (spec §11).
    pub fn precondition_required() -> Self {
        Self {
            status: StatusCode::PRECONDITION_REQUIRED,
            title: "Precondition Required",
            detail: "an If-Match header with the resource's current ETag is required to change an existing resource".into(),
            kind: "urn:turmeric:problem:precondition-required",
        }
    }

    /// The resource's owner is not the one the request presents (spec §11).
    pub fn managed_by(owner: &str) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            title: "Conflict",
            detail: format!(
                "the resource is managed by {owner}; send X-Turmeric-Managed-By: {owner}"
            ),
            kind: "urn:turmeric:problem:managed-by",
        }
    }

    /// Save-time validation could not reach the engine that will run a stored
    /// rule, so the write is refused instead of storing an unverified pattern.
    pub fn validation_unavailable() -> Self {
        Self::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "Service Unavailable",
            "the test-account rules could not be verified",
        )
    }

    pub fn restricted_reader_unavailable() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            title: "Restricted reader unavailable",
            detail: "the project's restricted read surface is not ready".into(),
            kind: ABOUT_BLANK,
        }
    }

    pub fn read_credential_changed() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            title: "Reader unavailable",
            detail: "the read credential changed or was revoked".into(),
            kind: ABOUT_BLANK,
        }
    }

    pub fn status_code(&self) -> StatusCode {
        self.status
    }

    pub fn detail(&self) -> &str {
        &self.detail
    }
}

impl IntoResponse for Problem {
    fn into_response(self) -> Response {
        let body = json!({
            "type": self.kind,
            "title": self.title,
            "status": self.status.as_u16(),
            "detail": self.detail,
        });
        let unauthorized = self.status == StatusCode::UNAUTHORIZED;
        let mut response = problem_document(self.status, body);
        if unauthorized {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }
}

/// An `application/problem+json` response whose body is already a complete
/// RFC 9457 document: an insight problem, or a failed job's stored problem.
pub(crate) fn problem_document(status: StatusCode, body: serde_json::Value) -> Response {
    let mut response = (status, axum::Json(body)).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/problem+json"),
    );
    response
}
