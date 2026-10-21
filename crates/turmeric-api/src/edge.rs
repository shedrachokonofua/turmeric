//! `GET /api/v1/edge/config`: the edge-credential endpoint the Go edge polls
//! (spec/edge.md "Edge configuration"). The route authenticates with an edge
//! credential, never the project `api_token`, and signs a fresh `tmc1` remote
//! config for every request.

use std::time::{SystemTime, UNIX_EPOCH};

use axum::{
    extract::{Request, State},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::json;
use subtle::ConstantTimeEq as _;
use turmeric_token::remote_config::{RemoteConfigClaims, sign as sign_remote_config};

use crate::{AppState, Problem};

/// The edge's view of the project, built from the config at startup. Empty
/// `credentials` means the endpoint answers 401 to everything: no edge client
/// of this project can be legitimate without one.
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
    /// `{autocapture, flush_interval_ms, navigation, sample_rate}`.
    pub remote_config: serde_json::Value,
}

/// Authenticated, non-secret body of the edge config endpoint. `presented`
/// comes from `Authorization: Bearer` with the scheme already stripped; None
/// means there was no usable header at all. Returns the 200 response with the
/// nine contract keys and `Cache-Control: no-store`, or a 401 problem.
pub fn edge_config_response(
    edge: &EdgeSettings,
    project_id: &str,
    presented: Option<&str>,
) -> Result<Response, Problem> {
    let ok = is_credential(edge, presented);
    if !ok {
        return Err(Problem::unauthorized());
    }
    let sdk = edge
        .sdk
        .as_ref()
        .map(|(path, integrity)| json!({"path": path, "integrity": integrity}));
    let remote_config = RemoteConfigClaims {
        kid: edge.active_kid.clone(),
        project: project_id.to_owned(),
        version: edge.remote_config_version,
        iat: now_unix(),
        config: edge.remote_config.clone(),
    };
    let body = json!({
        "v": 1,
        "project": project_id,
        "signing_key": {
            "kid": edge.active_kid,
            "key": URL_SAFE_NO_PAD.encode(&edge.active_key),
        },
        "allowed_origins": edge.allowed_origins,
        "token_ttl_secs": edge.token_ttl_secs,
        "consent": {"mode": edge.consent_mode},
        "sdk": sdk,
        "remote_config": sign_remote_config(&remote_config, &edge.active_key),
        "max_age_secs": edge.max_age_secs,
    });
    let mut response = (StatusCode::OK, axum::Json(body)).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("no-store"),
    );
    Ok(response)
}

/// Constant-time comparison against every configured credential. Empty
/// credentials never match, so a project without edge credentials serves 401
/// even to an empty bearer token.
fn is_credential(edge: &EdgeSettings, presented: Option<&str>) -> bool {
    let Some(token) = presented else {
        return false;
    };
    // The presented token carries no length signal, so compare against a fixed
    // dummy when the list is empty and keep the work per candidate constant.
    let mut matched = false;
    let dummy = [0u8; 32];
    let candidates = if edge.credentials.is_empty() {
        &[][..]
    } else {
        &edge.credentials[..]
    };
    for credential in candidates {
        if bytes_eq(token.as_bytes(), credential.as_bytes()) {
            matched = true;
        }
    }
    if candidates.is_empty() {
        matched = bytes_eq(token.as_bytes(), &dummy);
    }
    matched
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
/// api_token bearer layer: [`edge_config_response`] does the credential check.
pub async fn config_route(State(state): State<AppState>, request: Request) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    match edge_config_response(&state.edge, &state.project_id, presented) {
        Ok(response) => response,
        Err(problem) => problem.into_response(),
    }
}