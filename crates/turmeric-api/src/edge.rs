//! Database-backed edge configuration selected by `X-Turmeric-Project`.

use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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

use crate::{AppState, Problem, jwt};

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
fn build_body(view: EdgeConfigView<'_>, remote_config_iat: i64) -> Value {
    let sdk = view
        .sdk
        .map(|(path, integrity)| json!({"path": path, "integrity": integrity}));
    let remote_config = RemoteConfigClaims {
        kid: view.kid.to_owned(),
        project: view.project_id.to_owned(),
        version: view.remote_config_version,
        iat: remote_config_iat,
        config: view.remote_config.clone(),
    };
    json!({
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
    })
}

fn render(view: EdgeConfigView<'_>) -> Response {
    let body = build_body(view, now_unix());
    let mut response = (StatusCode::OK, axum::Json(body)).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn snapshot_enabled() -> bool {
    matches!(
        std::env::var("TURMERIC_ENABLE_EDGE_SNAPSHOT").as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE") | Ok("yes")
    )
}

struct SnapshotJwtConfig {
    issuer: String,
    audience: String,
    subject: String,
}

fn snapshot_jwt_config() -> Option<SnapshotJwtConfig> {
    if !snapshot_enabled() {
        return None;
    }
    let issuer = std::env::var("TURMERIC_EDGE_SNAPSHOT_JWT_ISSUER")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())?;
    let subject = std::env::var("TURMERIC_EDGE_SNAPSHOT_JWT_SUBJECT")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())?;
    let audience = std::env::var("TURMERIC_EDGE_SNAPSHOT_JWT_AUDIENCE")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "turmeric-edge-snapshot".to_owned());
    Some(SnapshotJwtConfig {
        issuer,
        audience,
        subject,
    })
}

fn snapshot_jwks() -> Option<&'static (jwt::JwksCache, reqwest::Client)> {
    static CACHE: OnceLock<Option<(jwt::JwksCache, reqwest::Client)>> = OnceLock::new();
    CACHE
        .get_or_init(|| {
            reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .ok()
                .map(|http| (jwt::JwksCache::default(), http))
        })
        .as_ref()
}

/// Internal snapshot endpoint for `aether-edge-telemetry` KV/R2 sync.
///
/// Keyless, fail-closed authentication: disabled (`404`) unless
/// `TURMERIC_ENABLE_EDGE_SNAPSHOT=1` AND both `TURMERIC_EDGE_SNAPSHOT_JWT_ISSUER`
/// and `TURMERIC_EDGE_SNAPSHOT_JWT_SUBJECT` are set. Requires a valid asymmetric
/// Kubernetes projected ServiceAccount Bearer JWT matching issuer, audience, and
/// exact subject (`401` missing/invalid, `403` wrong subject).
///
/// Uses a deterministic `iat` derived from `remote_config_version` so unchanged
/// projects hash identically across 30s polls without churning Cloudflare KV.
pub async fn snapshot_route(State(state): State<AppState>, request: Request) -> Response {
    let Some(jwt_cfg) = snapshot_jwt_config() else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let Some(token) = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Problem::unauthorized().into_response();
    };
    let Some((jwks, http)) = snapshot_jwks() else {
        return Problem::internal().into_response();
    };
    if let Err(problem) = jwt::verify_service_jwt(
        jwks,
        http,
        token,
        &jwt_cfg.issuer,
        &jwt_cfg.audience,
        &jwt_cfg.subject,
    )
    .await
    {
        return problem.into_response();
    }
    let entries = match state.control.edge_snapshot().await {
        Ok(entries) => entries,
        Err(error) => {
            tracing::error!(
                event = "edge.snapshot.failed",
                error = %error,
                "reading edge snapshot from the control plane failed"
            );
            return Problem::internal().into_response();
        }
    };
    let sdk = state
        .sdk
        .as_ref()
        .map(|(path, integrity)| (path.as_str(), integrity.as_str()));
    let sdk_assets: Vec<&str> = sdk.map(|(path, _)| vec![path]).unwrap_or_default();
    let projects: Vec<Value> = entries
        .iter()
        .map(|entry| {
            let config = build_body(
                EdgeConfigView {
                    project_id: &entry.config.ch_project_id,
                    kid: &entry.config.active_kid,
                    key: &entry.config.active_key,
                    allowed_origins: &entry.config.allowed_origins,
                    token_ttl_secs: entry.config.token_ttl_secs,
                    consent_mode: &entry.config.consent_mode,
                    sdk,
                    remote_config_version: entry.config.remote_config_version,
                    remote_config: &entry.config.remote_config,
                    max_age_secs: entry.config.edge_config_max_age_secs,
                },
                i64::from(entry.config.remote_config_version),
            );
            json!({
                "project_id": entry.project_id,
                "credential_hashes": entry.credential_hashes,
                "config": config,
            })
        })
        .collect();
    let mut response = (
        StatusCode::OK,
        axum::Json(json!({
            "projects": projects,
            "sdk_assets": sdk_assets,
        })),
    )
        .into_response();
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
