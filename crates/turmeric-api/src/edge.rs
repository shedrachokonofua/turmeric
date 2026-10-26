//! Database-backed edge configuration selected by `X-Turmeric-Project`.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::{
    extract::{Request, State},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::{Value, json};
use turmeric_control::Error as ControlError;
use turmeric_token::remote_config::{RemoteConfigClaims, sign as sign_remote_config};
use uuid::Uuid;

use crate::{AppState, Problem};

/// The header that selects the project when the route reads the control plane.
pub const PROJECT_HEADER: &str = "x-turmeric-project";


struct EdgeConfigView<'a> {
    project_id: &'a str,
    kid: &'a str,
    key: &'a [u8],
    allowed_origins: &'a [String],
    token_ttl_secs: u32,
    consent_mode: &'a str,
    sdk: Option<(&'a str, &'a str)>,
    remote_config_version: u32,
    remote_config: &'a Value,
    max_age_secs: u32,
}

/// The nine contract keys, with a remote config signed for this response.
fn render(view: EdgeConfigView<'_>) -> Response {
    let sdk = view
        .sdk
        .map(|(path, integrity)| json!({"path": path, "integrity": integrity}));
    let remote_config = RemoteConfigClaims {
        kid: view.kid.to_owned(),
        project: view.project_id.to_owned(),
        version: view.remote_config_version,
        iat: now_unix(),
        config: view.remote_config.clone(),
    };
    let body = json!({
        "v": 1,
        "project": view.project_id,
        "signing_key": {
            "kid": view.kid,
            "key": URL_SAFE_NO_PAD.encode(view.key),
        },
        "allowed_origins": view.allowed_origins,
        "token_ttl_secs": view.token_ttl_secs,
        "consent": {"mode": view.consent_mode},
        "sdk": sdk,
        "remote_config": sign_remote_config(&remote_config, view.key),
        "max_age_secs": view.max_age_secs,
    });
    let mut response = (StatusCode::OK, axum::Json(body)).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}


fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Authenticate the project's database edge credential, independently of API tokens.
pub async fn config_route(State(state): State<AppState>, request: Request) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    let control = &state.control;
    let project = request
        .headers()
        .get(PROJECT_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| Uuid::parse_str(value).ok());
    let (Some(project), Some(presented)) = (project, presented) else {
        return Problem::unauthorized().into_response();
    };
    match control.edge_authenticate(project, presented).await {
        Ok(config) => {
            let sdk = state
                .sdk
                .as_ref()
                .map(|(path, integrity)| (path.as_str(), integrity.as_str()));
            render(EdgeConfigView {
                project_id: &config.ch_project_id,
                kid: &config.active_kid,
                key: &config.active_key,
                allowed_origins: &config.allowed_origins,
                token_ttl_secs: config.token_ttl_secs,
                consent_mode: &config.consent_mode,
                sdk,
                remote_config_version: config.remote_config_version,
                remote_config: &config.remote_config,
                max_age_secs: config.edge_config_max_age_secs,
            })
        }
        Err(ControlError::Unauthorized) => Problem::unauthorized().into_response(),
        Err(error) => {
            tracing::error!(
                event = "edge.config.failed",
                error = %error,
                "reading the project from the control plane failed"
            );
            Problem::internal().into_response()
        }
    }
}
