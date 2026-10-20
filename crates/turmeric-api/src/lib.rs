//! The read API over stored events (spec §11, minimal form) and the embedded UI
//! served at `/app`. Every `/api` route requires the project's bearer token;
//! every query is bound to the configured project id.

pub mod assets;
pub mod events;

use std::net::SocketAddr;
use std::sync::Arc;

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

/// Shared by every request. `api_token` is the project's bearer token; the
/// routes compare it in constant time.
#[derive(Clone)]
pub struct AppState {
    pub project_id: Arc<str>,
    pub api_token: Arc<str>,
    pub clickhouse: clickhouse::Client,
}

/// Everything the API role needs to start. `api_token` is compared against the
/// bearer token on every `/api` request.
pub struct ServeSettings {
    pub listen: SocketAddr,
    pub project_id: String,
    pub api_token: String,
    pub clickhouse: clickhouse::Client,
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
    let api = Router::new()
        .route("/api/v1/events", get(events::list))
        .route("/api/v1/events/counts", get(events::counts))
        .route_layer(middleware::from_fn_with_state(
            state.clone(),
            require_bearer,
        ));
    Router::new()
        .merge(api)
        .route("/healthz", get(healthz))
        .route("/", get(|| async { Redirect::permanent("/app/") }))
        .merge(assets::router())
        .with_state(state)
}

async fn healthz() -> StatusCode {
    StatusCode::OK
}

/// Lets a request through only with `Authorization: Bearer <api_token>`. The
/// comparison runs over the full token length so a wrong token leaks no prefix.
async fn require_bearer(
    axum::extract::State(state): axum::extract::State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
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

    pub fn internal() -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            title: "Internal Server Error",
            detail: "the query failed".into(),
        }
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
}
