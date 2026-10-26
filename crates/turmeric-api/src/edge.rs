//! `GET /api/v1/edge/config`: the edge-credential endpoint the Go edge polls
//! (spec/edge.md "Edge configuration"). The route authenticates with an edge
//! credential, never the project `api_token`, and signs a fresh `tmc1` remote
//! config for every request.
//!
//! With a control-plane database the request also selects its project with
//! `X-Turmeric-Project` (the project UUID); without `[control]` the route keeps
//! serving the static configuration, which M4-08 removes.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::{
    extract::{Request, State},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::{Value, json};
use subtle::ConstantTimeEq as _;
use turmeric_control::{Control, Error as ControlError};
use turmeric_token::remote_config::{RemoteConfigClaims, sign as sign_remote_config};
use uuid::Uuid;

use crate::{AppState, Problem};

/// The header that selects the project when the route reads the control plane.
pub const PROJECT_HEADER: &str = "x-turmeric-project";

/// The edge's view of the project. Without `[control]` it is built from the
/// config at startup; with it, `control` is set and all project fields except
/// `sdk` come from Postgres. Empty `credentials` means the static endpoint
/// answers 401 to everything: no edge client of this project can be legitimate
/// without one.
#[derive(Debug, Clone, Default)]
pub struct EdgeSettings {
    pub credentials: Vec<String>,
    pub active_kid: String,
    pub active_key: Vec<u8>,
    pub allowed_origins: Vec<String>,
    pub token_ttl_secs: u32,
    pub max_age_secs: u32,
    pub consent_mode: String,
    /// `(path, integrity)` of the embedded SDK asset, or none without one.
    pub sdk: Option<(String, String)>,
    pub remote_config_version: u32,
    /// `{autocapture, canvas, console, errors, flush_interval_ms, frustration, mask_all_text, navigation, network, network_bodies, profiling, replay, sample_rate, vitals}`.
    pub remote_config: serde_json::Value,
    /// `None` serves the static configuration above.
    pub control: Option<Control>,
}

/// Authenticated, non-secret body of the static edge config endpoint.
/// `presented` comes from `Authorization: Bearer` with the scheme already
/// stripped; None means there was no usable header at all. Returns the 200
/// response with the nine contract keys and `Cache-Control: no-store`, or a
/// 401 problem.
pub fn edge_config_response(
    edge: &EdgeSettings,
    project_id: &str,
    presented: Option<&str>,
) -> Result<Response, Problem> {
    if !is_credential(edge, presented) {
        return Err(Problem::unauthorized());
    }
    let sdk = edge
        .sdk
        .as_ref()
        .map(|(path, integrity)| (path.as_str(), integrity.as_str()));
    Ok(render(EdgeConfigView {
        project_id,
        kid: &edge.active_kid,
        key: &edge.active_key,
        allowed_origins: &edge.allowed_origins,
        token_ttl_secs: edge.token_ttl_secs,
        consent_mode: &edge.consent_mode,
        sdk,
        remote_config_version: edge.remote_config_version,
        remote_config: &edge.remote_config,
        max_age_secs: edge.max_age_secs,
    }))
}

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

/// Constant-time comparison against every configured credential. Empty
/// credentials never match, so a project without edge credentials serves 401
/// even to a well-formed bearer token.
fn is_credential(edge: &EdgeSettings, presented: Option<&str>) -> bool {
    if edge.credentials.is_empty() {
        // With nothing configured, burn one comparison against a dummy so a
        // probe cannot time-distinguish "no credentials" from "wrong token".
        return presented.is_some_and(|token| bytes_eq(token.as_bytes(), &[0u8; 32]));
    }
    presented.is_some_and(|token| {
        edge.credentials
            .iter()
            .any(|credential| bytes_eq(token.as_bytes(), credential.as_bytes()))
    })
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Compares both slices in time independent of where the first difference is,
/// so a wrong prefix of a credential leaks nothing.
fn bytes_eq(presented: &[u8], expected: &[u8]) -> bool {
    presented.ct_eq(expected).into()
}

/// The axum handler for `GET /api/v1/edge/config`, registered outside the
/// api_token bearer layer: [`edge_config_response`] does the credential check,
/// or `Control::edge_authenticate` when the control plane is configured.
pub async fn config_route(State(state): State<AppState>, request: Request) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    let Some(control) = state.edge.control.clone() else {
        return match edge_config_response(&state.edge, &state.project_id, presented) {
            Ok(response) => response,
            Err(problem) => problem.into_response(),
        };
    };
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
                .edge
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
