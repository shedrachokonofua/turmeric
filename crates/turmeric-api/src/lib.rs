//! The read API over stored events (spec §11, minimal form) and the embedded UI
//! served at `/app`. Every `/api` route requires the project's bearer token;
//! every query is bound to the configured project id.

mod access;
pub mod assets;
pub mod control;
mod definitions;
pub mod edge;
pub mod events;
pub mod replay;
pub mod sourcemaps;

pub use edge::EdgeSettings;

use std::net::SocketAddr;
use std::sync::Arc;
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
use subtle::ConstantTimeEq as _;
use turmeric_telemetry::Metrics;

/// Shared by every request. `api_token` is the project's bearer token; the
/// `/api` routes compare it in constant time. `edge` backs
/// `/api/v1/edge/config`, which keeps its own credential separate.
#[derive(Clone)]
pub struct AppState {
    pub project_id: Arc<str>,
    pub api_token: Arc<str>,
    pub clickhouse: clickhouse::Client,
    pub edge: Arc<EdgeSettings>,
    /// HTTP metrics (spec §18); injected so tests assert recordings from a
    /// fresh in-memory handle instead of the process-global one.
    pub metrics: Metrics,
    /// Object storage for replay chunks, assets and sourcemaps. `None` when
    /// this deployment stores no objects; object routes then answer 500.
    pub objects: Option<turmeric_objects::Storage>,
    /// Project KEKs that unwrap session DEKs. `None` when replay is off.
    /// Lookups run per request; unwrapped DEKs are not retained.
    pub kek_lookup: Option<replay::KekLookup>,
}

/// Everything the API role needs to start. `api_token` is compared against the
/// bearer token on every `/api` request; `edge` guards the edge config route.
pub struct ServeSettings {
    pub listen: SocketAddr,
    pub project_id: String,
    pub api_token: String,
    pub clickhouse: clickhouse::Client,
    pub edge: EdgeSettings,
    pub objects: Option<turmeric_objects::Storage>,
    pub kek_lookup: Option<replay::KekLookup>,
}

/// Binds `listen` and serves until `shutdown` resolves. The bind is the first
/// fallible step, so a port already in use surfaces here with its address.
pub async fn serve(
    settings: ServeSettings,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> anyhow::Result<()> {
    use anyhow::Context as _;
    let listen = settings.listen;
    let state = AppState {
        project_id: settings.project_id.into(),
        api_token: settings.api_token.into(),
        clickhouse: settings.clickhouse,
        edge: settings.edge.into(),
        metrics: turmeric_telemetry::metrics(),
        objects: settings.objects,
        kek_lookup: settings.kek_lookup,
    };
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .with_context(|| format!("binding {listen}"))?;
    axum::serve(listener, router(state))
        .with_graceful_shutdown(shutdown)
        .await
        .context("serving the read API")
}

pub fn router(state: AppState) -> Router {
    let mut api = Router::new()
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
    if state.edge.control.is_some() {
        api = api.merge(control::routes());
    }
    let api = api.route_layer(middleware::from_fn_with_state(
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

/// Lets a request through only with `Authorization: Bearer <api_token>`. The
/// comparison runs over the full token length so a wrong token leaks no prefix.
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
    if let Some(control) = &state.edge.control {
        return match presented {
            Some(token) => match control.authenticate(token).await {
                Ok(principal) => {
                    request.extensions_mut().insert(principal);
                    next.run(request).await
                }
                Err(turmeric_control::Error::Unauthorized) => {
                    Problem::unauthorized().into_response()
                }
                Err(_) => Problem::internal().into_response(),
            },
            None => Problem::unauthorized().into_response(),
        };
    }
    match presented {
        Some(token) if bytes_eq(token.as_bytes(), state.api_token.as_bytes()) => {
            next.run(request).await
        }
        _ => Problem::unauthorized().into_response(),
    }
}

fn bytes_eq(presented: &[u8], expected: &[u8]) -> bool {
    presented.ct_eq(expected).into()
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
        let mut response = (self.status, axum::Json(body)).into_response();
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/problem+json"),
        );
        if self.status == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_tokens_compare_equal() {
        assert!(bytes_eq(b"dev-api-token", b"dev-api-token"));
    }

    #[test]
    fn a_token_that_is_a_prefix_of_the_real_one_is_rejected() {
        assert!(!bytes_eq(b"dev-api", b"dev-api-token"));
    }

    #[test]
    fn a_token_that_differs_in_one_byte_is_rejected() {
        assert!(!bytes_eq(b"dev-api-tokeN", b"dev-api-token"));
    }

    use axum::body::{Body, to_bytes};
    use axum::http::Request as HttpRequest;
    use tower::ServiceExt as _;

    fn app() -> Router {
        router(AppState {
            project_id: "dev".into(),
            api_token: "dev-api-token".into(),
            clickhouse: clickhouse::Client::default().with_url("http://127.0.0.1:1"),
            edge: EdgeSettings::default().into(),
            metrics: Metrics::in_memory(),
            objects: None,
            kek_lookup: None,
        })
    }

    async fn send(path: &str, authorization: Option<&str>) -> Response {
        let mut request = HttpRequest::builder().uri(path);
        if let Some(value) = authorization {
            request = request.header(header::AUTHORIZATION, value);
        }
        app()
            .oneshot(request.body(Body::empty()).expect("request"))
            .await
            .expect("router responds")
    }

    async fn body_text(response: Response) -> String {
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        String::from_utf8(bytes.to_vec()).expect("utf-8 body")
    }

    #[tokio::test]
    async fn api_request_without_a_token_is_an_rfc_9457_problem() {
        let response = send("/api/v1/events", None).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/problem+json"
        );
        assert!(body_text(response).await.contains("\"status\":401"));
    }

    #[tokio::test]
    async fn api_request_with_a_wrong_token_is_rejected() {
        let response = send("/api/v1/events", Some("Bearer dev-api-tokeN")).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn api_request_with_a_non_bearer_scheme_is_rejected() {
        let response = send("/api/v1/events", Some("Basic ZGV2OmRldg==")).await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn healthz_needs_no_token() {
        let response = send("/healthz", None).await;
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn root_redirects_to_the_app() {
        let response = send("/", None).await;
        assert_eq!(response.status(), StatusCode::PERMANENT_REDIRECT);
        assert_eq!(response.headers()[header::LOCATION], "/app/");
    }

    #[tokio::test]
    async fn app_serves_the_built_shell_or_build_instructions() {
        let response = send("/app/", None).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_text(response).await;
        assert!(body.contains("<!doctype html>"));
        assert!(
            body.contains("/app/_app/")
                || body.contains("Turmeric UI not built: run bun run build in ui/")
        );
    }

    #[tokio::test]
    async fn bare_app_serves_the_same_shell_without_redirecting() {
        let response = send("/app", None).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            body_text(response).await,
            body_text(send("/app/", None).await).await
        );
    }

    #[tokio::test]
    async fn a_missing_asset_with_an_extension_is_not_found() {
        let response = send("/app/missing.js", None).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn http_requests_record_latency_by_route_and_status() {
        let metrics = Metrics::in_memory();
        let app = router(AppState {
            project_id: "dev".into(),
            api_token: "dev-api-token".into(),
            clickhouse: clickhouse::Client::default().with_url("http://127.0.0.1:1"),
            edge: EdgeSettings::default().into(),
            metrics: metrics.clone(),
            objects: None,
            kek_lookup: None,
        });
        for path in ["/healthz", "/api/v1/events", "/no-such-route"] {
            let response = app
                .clone()
                .oneshot(
                    HttpRequest::builder()
                        .uri(path)
                        .body(Body::empty())
                        .expect("request"),
                )
                .await
                .expect("router responds");
            let _ = response.status();
        }
        let snapshot = metrics.snapshot();
        assert_eq!(
            snapshot
                .histogram(
                    "turmeric.http.request_duration",
                    &[("route", "/healthz"), ("status", "200")]
                )
                .0,
            1
        );
        assert_eq!(
            snapshot
                .histogram(
                    "turmeric.http.request_duration",
                    &[("route", "/api/v1/events"), ("status", "401")]
                )
                .0,
            1
        );
        assert_eq!(
            snapshot
                .histogram(
                    "turmeric.http.request_duration",
                    &[("route", "unmatched"), ("status", "404")]
                )
                .0,
            1
        );
    }
}
