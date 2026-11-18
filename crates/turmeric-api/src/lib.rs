//! Database-authenticated read and control API, plus the embedded UI.

mod access;
pub mod assets;
pub mod control;
mod definitions;
pub mod edge;
pub mod events;
mod queries;
pub mod replay;
mod replay_shred;
pub mod runner;
pub mod sourcemaps;
mod sql;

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
}

impl AppState {
    /// The ClickHouse client for one authenticated project.
    ///
    /// `ch_project_id` is the id authorization already resolved. The factory
    /// derives `turmeric_ro_<ch_project_id>` and uses only the mounted
    /// password. A missing factory, a missing entry, or an invalid id is an
    /// internal problem whose body contains no secret and no writer client.
    pub fn project_reader(&self, ch_project_id: &str) -> Result<clickhouse::Client, Problem> {
        let Some(readers) = &self.readers else {
            tracing::error!("api: project-reader credentials are not configured");
            return Err(Problem::internal());
        };
        readers.reader(ch_project_id).map_err(|error| {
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
}

/// Binds `listen` and serves until `shutdown` resolves. The bind is the first
/// fallible step, so a port already in use surfaces here with its address.
pub async fn serve(
    settings: ServeSettings,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    use anyhow::Context as _;
    let listen = settings.listen;
    let nats = async_nats::connect(&settings.nats_url)
        .await
        .with_context(|| format!("connecting to NATS at {}", settings.nats_url))?;
    let state = AppState {
        control: settings.control.clone(),
        sdk: settings.sdk,
        clickhouse: settings.clickhouse.clone(),
        readers: settings.readers.clone(),
        metrics: turmeric_telemetry::metrics(),
        objects: settings.objects,
        kek_lookup: settings.kek_lookup,
        nats: Some(nats),
    };
    let jobs = settings.readers.clone().map(|readers| {
        let runner = runner::Runner::new(
            settings.control,
            settings.clickhouse,
            readers,
            turmeric_telemetry::metrics(),
            format!("api-{}", listen),
            runner::DEFAULT_LEASE_TTL,
        );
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
    server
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
    let api = api.merge(sql::routes());
    let api = api
        .merge(control::routes())
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_bearer,
        ));
    Router::new()
        .merge(api)
        .route("/api/v1/edge/config", get(edge::config_route))
        .route("/healthz", get(healthz))
        .route("/", get(|| async { Redirect::permanent("/app/") }))
        .merge(assets::router())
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

/// Authenticate database API tokens and attach their current principal.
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
    match presented {
        Some(token) => match state.control.authenticate(token).await {
            Ok(principal) => {
                request.extensions_mut().insert(principal);
                next.run(request).await
            }
            Err(turmeric_control::Error::Unauthorized) => Problem::unauthorized().into_response(),
            Err(_) => Problem::internal().into_response(),
        },
        None => Problem::unauthorized().into_response(),
    }
}

/// An RFC 9457 `application/problem+json` error response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Problem {
    status: StatusCode,
    title: &'static str,
    detail: String,
}

impl Problem {
    pub fn unauthorized() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            title: "Unauthorized",
            detail: "a valid bearer token is required".into(),
        }
    }

    pub fn bad_request(detail: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            title: "Bad Request",
            detail: detail.into(),
        }
    }

    pub fn forbidden() -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            title: "Forbidden",
            detail: "the token is not valid for this project".into(),
        }
    }

    pub fn not_found() -> Self {
        Self::not_found_detail("not found")
    }

    pub fn not_found_detail(detail: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            title: "Not Found",
            detail: detail.into(),
        }
    }

    pub fn internal() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            title: "Internal Server Error",
            detail: "the query failed".into(),
        }
    }

    /// The route's own response cap, distinct from a ClickHouse profile limit.
    pub fn result_too_large(detail: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            title: "Query result too large",
            detail: detail.into(),
        }
    }

    pub fn too_many(detail: impl Into<String>) -> Self {
        Self {
            status: StatusCode::TOO_MANY_REQUESTS,
            title: "Too Many Requests",
            detail: detail.into(),
        }
    }

    /// A restricted principal on a route that needs the native restricted
    /// read surface. Distinct from a control-plane outage.
    pub fn restricted_unavailable() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            title: "Restricted SQL unavailable",
            detail: "this deployment has no published restricted read surface".into(),
        }
    }

    pub fn unavailable() -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            title: "Service Unavailable",
            detail: "the control plane is unavailable".into(),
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
            "type": "about:blank",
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
