use axum::{
    Json,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Redirect, Response},
};
use base64::Engine as _;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{AppState, Problem};

use super::{OIDC_COOKIE_NAME, extract_session_cookie};

// ============================================================================
// Browser OIDC Login (Keycloak / Standard OIDC Authorization Code Flow)
// ============================================================================

struct OidcEnv {
    issuer: String,
    client_id: String,
    client_secret: String,
    redirect_uri: String,
}

impl OidcEnv {
    fn from_env() -> Option<Self> {
        let issuer = std::env::var("TURMERIC_OIDC_ISSUER").ok()?;
        let client_id = std::env::var("TURMERIC_OIDC_CLIENT_ID").ok()?;
        if issuer.trim().is_empty() || client_id.trim().is_empty() {
            return None;
        }
        let client_secret = std::env::var("TURMERIC_OIDC_CLIENT_SECRET").unwrap_or_default();
        let redirect_uri = std::env::var("TURMERIC_OIDC_REDIRECT_URI")
            .unwrap_or_else(|_| "https://turmeric.home.shdr.ch/auth/callback".to_owned());
        Some(Self {
            issuer: issuer.trim_end_matches('/').to_owned(),
            client_id,
            client_secret,
            redirect_uri,
        })
    }
}

pub(super) async fn oidc_config() -> Json<Value> {
    let cfg = OidcEnv::from_env();
    Json(json!({
        "oidc_enabled": cfg.is_some(),
        "login_url": cfg.as_ref().map(|_| "/auth/login"),
    }))
}

pub(super) async fn oidc_login() -> Result<Response, Problem> {
    let Some(cfg) = OidcEnv::from_env() else {
        return Err(Problem::new(
            StatusCode::NOT_IMPLEMENTED,
            "OIDC Not Configured",
            "Set TURMERIC_OIDC_ISSUER and TURMERIC_OIDC_CLIENT_ID to enable browser SSO.",
        ));
    };
    let state_token = Uuid::new_v4().simple().to_string();
    let auth_url = format!(
        "{}/protocol/openid-connect/auth?response_type=code&client_id={}&redirect_uri={}&scope=openid%20email%20profile&state={}",
        cfg.issuer,
        url::form_urlencoded::byte_serialize(cfg.client_id.as_bytes()).collect::<String>(),
        url::form_urlencoded::byte_serialize(cfg.redirect_uri.as_bytes()).collect::<String>(),
        state_token
    );
    let cookie = format!(
        "turmeric_oidc_state={state_token}; Path=/auth; HttpOnly; SameSite=Lax; Secure; Max-Age=600"
    );
    let mut resp = Redirect::temporary(&auth_url).into_response();
    if let Ok(val) = header::HeaderValue::from_str(&cookie) {
        resp.headers_mut().append(header::SET_COOKIE, val);
    }
    Ok(resp)
}

#[derive(Deserialize)]
pub(super) struct OidcCallbackQuery {
    code: String,
    state: String,
}

pub(super) async fn oidc_callback(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<OidcCallbackQuery>,
) -> Result<Response, Problem> {
    let Some(cfg) = OidcEnv::from_env() else {
        return Err(Problem::unauthorized());
    };
    // Verify CSRF state cookie
    let expected_state = headers
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| {
            raw.split(';').find_map(|part| {
                part.trim()
                    .strip_prefix("turmeric_oidc_state=")
                    .map(str::to_owned)
            })
        });
    if expected_state.as_deref() != Some(query.state.as_str()) {
        return Err(Problem::bad_request("invalid OIDC state"));
    }

    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()
        .map_err(|_| Problem::internal())?;
    let token_resp = client
        .post(format!("{}/protocol/openid-connect/token", cfg.issuer))
        .form(&[
            ("grant_type", "authorization_code"),
            ("code", query.code.as_str()),
            ("redirect_uri", cfg.redirect_uri.as_str()),
            ("client_id", cfg.client_id.as_str()),
            ("client_secret", cfg.client_secret.as_str()),
        ])
        .send()
        .await
        .map_err(|e| {
            tracing::error!(error = %e, "OIDC token exchange failed");
            Problem::unauthorized()
        })?;
    if !token_resp.status().is_success() {
        return Err(Problem::unauthorized());
    }
    let token_body: Value = token_resp
        .json()
        .await
        .map_err(|_| Problem::unauthorized())?;
    let id_token = token_body["id_token"]
        .as_str()
        .ok_or_else(Problem::unauthorized)?;

    // Decode verified-by-TLS token endpoint ID token payload claims
    let payload_b64 = id_token
        .split('.')
        .nth(1)
        .ok_or_else(Problem::unauthorized)?;
    let payload_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload_b64)
        .map_err(|_| Problem::unauthorized())?;
    let claims: Value =
        serde_json::from_slice(&payload_bytes).map_err(|_| Problem::unauthorized())?;
    let sub = claims["sub"].as_str().ok_or_else(Problem::unauthorized)?;
    let email = claims["email"].as_str().unwrap_or("");

    let Some((org_id, member_id, role)) = state.control.resolve_oidc_subject(sub, email).await?
    else {
        return Err(Problem::forbidden());
    };
    let session_token = state
        .control
        .create_oidc_session(org_id, member_id, sub, email, role, 86_400 * 7)
        .await?;

    let session_cookie = format!(
        "{OIDC_COOKIE_NAME}={session_token}; Path=/; HttpOnly; SameSite=Lax; Secure; Max-Age={}",
        86_400 * 7
    );
    let clear_state = "turmeric_oidc_state=; Path=/auth; HttpOnly; SameSite=Lax; Secure; Max-Age=0";
    let mut resp = Redirect::temporary("/app/").into_response();
    if let Ok(v) = header::HeaderValue::from_str(&session_cookie) {
        resp.headers_mut().append(header::SET_COOKIE, v);
    }
    if let Ok(v) = header::HeaderValue::from_str(clear_state) {
        resp.headers_mut().append(header::SET_COOKIE, v);
    }
    Ok(resp)
}

pub(super) async fn oidc_logout(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Some(tok) = extract_session_cookie(&headers) {
        let _ = state.control.delete_oidc_session(&tok).await;
    }
    let clear = format!("{OIDC_COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Secure; Max-Age=0");
    let mut resp = Redirect::temporary("/app/").into_response();
    if let Ok(v) = header::HeaderValue::from_str(&clear) {
        resp.headers_mut().append(header::SET_COOKIE, v);
    }
    resp
}
