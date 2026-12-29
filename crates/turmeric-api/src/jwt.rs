//! OIDC & workload Bearer JWT verification with cached JWKS discovery.
//!
//! Mirrors `pop-api`'s JWKS cache and `daimyo-identity`'s asymmetric algorithm
//! checks:
//! - Accepts only asymmetric signature algorithms (`RS*`, `PS*`, `ES256/384`, `EdDSA`).
//! - Lazily fetches `{issuer}/.well-known/openid-configuration` → `jwks_uri`,
//!   caching keys for 5 minutes with a 30-second forced-refresh cooldown on
//!   unknown `kid` misses (single-flight under a write lock).
//! - Maps IdP/JWKS network failures to `503 Service Unavailable`, never `401`.
//! - Fails closed (`403`) on unmapped OIDC users (never synthesizes `Actor::Platform`).
//! - Supports `catalog_service_accounts` (e.g. `service-account-meridian-exchange`)
//!   that receive a `catalog_only` principal allowed only on MCP `initialize`,
//!   `ping`, and `tools/list`.

use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use jsonwebtoken::jwk::{Jwk, JwkSet, KeyAlgorithm, PublicKeyUse};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::RwLock;
use turmeric_control::{Actor, Control, OrgGrant, Principal, Role, Scope};
use uuid::Uuid;

use crate::Problem;

/// How long a fetched JWKS stays fresh before re-fetching.
const JWKS_TTL: Duration = Duration::from_secs(5 * 60);

/// Minimum gap between forced refreshes triggered by an unknown `kid` miss.
const FORCE_REFRESH_COOLDOWN: Duration = Duration::from_secs(30);

/// Asymmetric signature algorithms accepted for Bearer JWTs.
const ALLOWED_ALGORITHMS: [Algorithm; 9] = [
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];

/// How verified tokens from an issuer map to Turmeric principals.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JwtIssuerKind {
    /// Human OIDC issuer (e.g. Keycloak): resolves all live `members` rows
    /// across orgs by `sub`, `preferred_username`, or `email`.
    OidcUser,
    /// External workload issuer (e.g. Daimyo org issuer): maps `agent` claim
    /// to configured orgs, role, and scopes under `Actor::Workload(...)`.
    Workload,
}

/// Per-agent permission override for a [`JwtIssuerKind::Workload`] issuer.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct WorkloadGrantConfig {
    pub role: String,
    #[serde(default)]
    pub scopes: Vec<String>,
    #[serde(default)]
    pub orgs: Option<Vec<String>>,
}

/// Configuration for one trusted OIDC / workload JWT issuer (`[[api.jwt_issuers]]`).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct JwtIssuerConfig {
    pub issuer: String,
    pub audience: String,
    pub kind: JwtIssuerKind,
    /// Optional allowlist of `azp` / `client_id` values. Empty allows any client.
    #[serde(default)]
    pub clients: Vec<String>,
    /// Service account usernames/subjects (e.g. `service-account-meridian-exchange`)
    /// granted a `catalog_only` principal for MCP tool discovery (`tools/list`).
    #[serde(default)]
    pub catalog_service_accounts: Vec<String>,
    /// Organization slugs (or `["*"]`) accessible to workload tokens from this issuer.
    #[serde(default)]
    pub orgs: Vec<String>,
    /// Default role for workload tokens without a specific `agent_grants` entry.
    #[serde(default = "default_viewer_role")]
    pub default_role: String,
    /// Default scopes for workload tokens without a specific `agent_grants` entry.
    #[serde(default)]
    pub default_scopes: Vec<String>,
    /// Per-`agent` claim role/scope overrides for workload tokens.
    #[serde(default)]
    pub agent_grants: BTreeMap<String, WorkloadGrantConfig>,
    /// Required claim equality constraints for [`JwtIssuerKind::Workload`] tokens.
    /// Every configured claim key must be present and match one of the allowed
    /// strings (JSON booleans and integers are compared in canonical string form,
    /// e.g. `"true"` / `"false"` / `"123"`; arrays, objects, null, and missing
    /// claims are rejected). Empty imposes no extra claim restriction.
    #[serde(default)]
    pub bound_claims: BTreeMap<String, Vec<String>>,
}

fn default_viewer_role() -> String {
    "viewer".to_owned()
}

impl JwtIssuerConfig {
    /// Validates issuer URL, audience, roles, and scopes at config load time.
    pub fn validate(&self) -> Result<(), String> {
        let issuer = self.issuer.trim().trim_end_matches('/');
        if !url::Url::parse(issuer)
            .is_ok_and(|u| matches!(u.scheme(), "http" | "https") && u.host_str().is_some())
        {
            return Err(format!(
                "api.jwt_issuers.issuer {:?} must be an http:// or https:// URL",
                self.issuer
            ));
        }
        if self.audience.trim().is_empty() {
            return Err(format!(
                "api.jwt_issuers.audience for {:?} must not be empty",
                self.issuer
            ));
        }
        Role::from_str(&self.default_role)
            .map_err(|e| format!("api.jwt_issuers.default_role for {:?}: {e}", self.issuer))?;
        for scope in &self.default_scopes {
            Scope::from_str(scope).map_err(|e| {
                format!("api.jwt_issuers.default_scopes for {:?}: {e}", self.issuer)
            })?;
        }
        for (agent, grant) in &self.agent_grants {
            Role::from_str(&grant.role).map_err(|e| {
                format!(
                    "api.jwt_issuers.agent_grants.{agent}.role for {:?}: {e}",
                    self.issuer
                )
            })?;
            for scope in &grant.scopes {
                Scope::from_str(scope).map_err(|e| {
                    format!(
                        "api.jwt_issuers.agent_grants.{agent}.scopes for {:?}: {e}",
                        self.issuer
                    )
                })?;
            }
        }
        for (claim, values) in &self.bound_claims {
            if claim.trim().is_empty() {
                return Err(format!(
                    "api.jwt_issuers.bound_claims for {:?}: claim key must not be empty",
                    self.issuer
                ));
            }
            if values.is_empty() {
                return Err(format!(
                    "api.jwt_issuers.bound_claims.{claim} for {:?}: allowed values list must not be empty",
                    self.issuer
                ));
            }
            if values.iter().any(|v| v.trim().is_empty()) {
                return Err(format!(
                    "api.jwt_issuers.bound_claims.{claim} for {:?}: allowed values must not contain empty strings",
                    self.issuer
                ));
            }
        }
        Ok(())
    }

    fn normalized_issuer(&self) -> &str {
        self.issuer.trim().trim_end_matches('/')
    }
}

#[derive(Debug)]
enum JwtError {
    Unauthorized,
    Forbidden(String),
    Upstream(String),
    Internal(String),
}

impl JwtError {
    fn into_problem(self) -> Problem {
        match self {
            Self::Unauthorized => Problem::unauthorized(),
            Self::Forbidden(detail) => Problem::new(StatusCode::FORBIDDEN, "Forbidden", detail),
            Self::Upstream(detail) => Problem::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "Service Unavailable",
                detail,
            ),
            Self::Internal(detail) => {
                tracing::error!(detail = %detail, "api: jwt authentication internal error");
                Problem::internal()
            }
        }
    }
}

#[derive(Debug)]
struct CachedIssuer {
    jwks_uri: String,
    keys: HashMap<String, Jwk>,
    fetched_at: Instant,
    last_miss: Option<Instant>,
}

/// Single-flight JWKS cache keyed by normalized issuer URL.
#[derive(Debug, Default)]
pub struct JwksCache {
    inner: RwLock<HashMap<String, CachedIssuer>>,
}

impl JwksCache {
    async fn key_for(
        &self,
        http: &reqwest::Client,
        issuer: &str,
        kid: Option<&str>,
    ) -> Result<Jwk, JwtError> {
        if let Some(jwk) = self.cached_fresh(issuer, kid).await {
            return Ok(jwk);
        }
        let mut inner = self.inner.write().await;
        let now = Instant::now();
        let stale = match inner.get(issuer) {
            None => true,
            Some(c) => now.duration_since(c.fetched_at) >= JWKS_TTL,
        };
        let blocked = !stale
            && inner
                .get(issuer)
                .and_then(|c| c.last_miss)
                .is_some_and(|m| now.duration_since(m) < FORCE_REFRESH_COOLDOWN);
        if !blocked {
            let known_uri = inner.get(issuer).map(|c| c.jwks_uri.clone());
            let fetched = fetch_keys(http, issuer, known_uri).await?;
            inner.insert(
                issuer.to_owned(),
                CachedIssuer {
                    fetched_at: Instant::now(),
                    last_miss: None,
                    ..fetched
                },
            );
        }
        match inner.get(issuer).and_then(|c| pick(c, kid)) {
            Some(jwk) => Ok(jwk),
            None => {
                if let Some(c) = inner.get_mut(issuer) {
                    c.last_miss = Some(Instant::now());
                }
                Err(JwtError::Unauthorized)
            }
        }
    }

    async fn cached_fresh(&self, issuer: &str, kid: Option<&str>) -> Option<Jwk> {
        let inner = self.inner.read().await;
        let cached = inner.get(issuer)?;
        if Instant::now().duration_since(cached.fetched_at) >= JWKS_TTL {
            return None;
        }
        pick(cached, kid)
    }
}

fn pick(cached: &CachedIssuer, kid: Option<&str>) -> Option<Jwk> {
    match kid {
        Some(kid) => cached.keys.get(kid).cloned(),
        None if cached.keys.len() == 1 => cached.keys.values().next().cloned(),
        None => None,
    }
}

async fn fetch_keys(
    http: &reqwest::Client,
    issuer: &str,
    known_uri: Option<String>,
) -> Result<CachedIssuer, JwtError> {
    let jwks_uri = match known_uri {
        Some(uri) => uri,
        None => {
            let discovery: Value = http
                .get(format!(
                    "{}/.well-known/openid-configuration",
                    issuer.trim_end_matches('/')
                ))
                .send()
                .await
                .map_err(|e| JwtError::Upstream(format!("OIDC discovery failed: {e}")))?
                .error_for_status()
                .map_err(|e| JwtError::Upstream(format!("OIDC discovery failed: {e}")))?
                .json()
                .await
                .map_err(|e| JwtError::Upstream(format!("invalid OIDC discovery document: {e}")))?;
            discovery
                .get("jwks_uri")
                .and_then(Value::as_str)
                .ok_or_else(|| JwtError::Upstream("OIDC discovery missing jwks_uri".to_owned()))?
                .to_owned()
        }
    };
    let set: JwkSet = http
        .get(&jwks_uri)
        .header(
            reqwest::header::ACCEPT,
            "application/jwk-set+json, application/json, */*",
        )
        .send()
        .await
        .map_err(|e| JwtError::Upstream(format!("JWKS fetch failed: {e}")))?
        .error_for_status()
        .map_err(|e| JwtError::Upstream(format!("JWKS fetch failed: {e}")))?
        .json()
        .await
        .map_err(|e| JwtError::Upstream(format!("invalid JWKS document: {e}")))?;

    let mut keys = HashMap::new();
    for jwk in set.keys {
        if matches!(jwk.common.public_key_use, Some(PublicKeyUse::Encryption)) {
            continue;
        }
        if let Some(kid) = jwk.common.key_id.clone() {
            keys.insert(kid, jwk);
        }
    }
    if keys.is_empty() {
        return Err(JwtError::Upstream(
            "JWKS contains no signing keys".to_owned(),
        ));
    }
    Ok(CachedIssuer {
        jwks_uri,
        keys,
        fetched_at: Instant::now(),
        last_miss: None,
    })
}

/// Verifies Bearer JWTs against configured OIDC and workload issuers.
pub struct JwtVerifier {
    issuers: Vec<JwtIssuerConfig>,
    jwks: JwksCache,
    http: reqwest::Client,
}

impl JwtVerifier {
    pub fn new(issuers: Vec<JwtIssuerConfig>) -> anyhow::Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self {
            issuers,
            jwks: JwksCache::default(),
            http,
        })
    }

    pub fn is_empty(&self) -> bool {
        self.issuers.is_empty()
    }

    /// Verifies `token` and maps it to a Turmeric [`Principal`].
    pub async fn verify(&self, control: &Control, token: &str) -> Result<Principal, Problem> {
        self.verify_inner(control, token)
            .await
            .map_err(JwtError::into_problem)
    }

    async fn verify_inner(&self, control: &Control, token: &str) -> Result<Principal, JwtError> {
        let header = decode_header(token).map_err(|_| JwtError::Unauthorized)?;
        if !ALLOWED_ALGORITHMS.contains(&header.alg) {
            return Err(JwtError::Unauthorized);
        }

        let unverified = peek_claims(token)?;
        let raw_iss = unverified
            .get("iss")
            .and_then(Value::as_str)
            .ok_or(JwtError::Unauthorized)?;
        let normalized_iss = raw_iss.trim_end_matches('/');

        let cfg = self
            .issuers
            .iter()
            .find(|c| c.normalized_issuer() == normalized_iss)
            .ok_or(JwtError::Unauthorized)?;

        let jwk = self
            .jwks
            .key_for(&self.http, normalized_iss, header.kid.as_deref())
            .await?;

        if let Some(pinned) = jwk.common.key_algorithm
            && pinned != KeyAlgorithm::from(header.alg)
        {
            return Err(JwtError::Unauthorized);
        }

        let decoding_key = DecodingKey::from_jwk(&jwk).map_err(|_| JwtError::Unauthorized)?;
        let mut validation = Validation::new(header.alg);
        validation.set_issuer(&[raw_iss]);
        validation.set_audience(std::slice::from_ref(&cfg.audience));
        validation.set_required_spec_claims(&["exp", "aud", "iss", "sub"]);
        validation.leeway = 60;

        let verified = decode::<Value>(token, &decoding_key, &validation)
            .map_err(|_| JwtError::Unauthorized)?;
        let claims = verified.claims;

        let sub = claims
            .get("sub")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or(JwtError::Unauthorized)?
            .to_owned();
        let client_id = claims
            .get("azp")
            .or_else(|| claims.get("client_id"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let preferred_username = claims
            .get("preferred_username")
            .and_then(Value::as_str)
            .unwrap_or("");
        let email = claims.get("email").and_then(Value::as_str).unwrap_or("");
        let on_behalf_of = act_root(&claims);

        if !cfg.clients.is_empty() {
            let allowed = client_id
                .as_deref()
                .is_some_and(|cid| cfg.clients.iter().any(|allowed| allowed == cid));
            if !allowed {
                return Err(JwtError::Forbidden(
                    "token client is not authorized for this issuer".to_owned(),
                ));
            }
        }

        // Catalog-only discovery service account (e.g. Meridian `meridian-exchange`
        // calling `tools/list` with client_credentials).
        if cfg
            .catalog_service_accounts
            .iter()
            .any(|sa| (!preferred_username.is_empty() && sa == preferred_username) || sa == &sub)
        {
            let label = client_id.clone().unwrap_or_else(|| sub.clone());
            return Ok(Principal {
                org: Uuid::nil(),
                actor: Actor::Workload(label),
                role: Role::Viewer,
                scopes: Vec::new(),
                project: None,
                org_grants: Some(Vec::new()),
                catalog_only: true,
                jwt_subject: Some(sub),
                client_id,
                on_behalf_of,
            });
        }

        match cfg.kind {
            JwtIssuerKind::OidcUser => {
                let grants = control
                    .resolve_oidc_memberships(&sub, preferred_username, email)
                    .await
                    .map_err(|e| JwtError::Internal(e.to_string()))?;
                if grants.is_empty() {
                    return Err(JwtError::Forbidden(
                        "no Turmeric organization memberships found for caller".to_owned(),
                    ));
                }
                let primary = grants[0].clone();
                Ok(Principal {
                    org: primary.org_id,
                    actor: primary.actor,
                    role: primary.role,
                    scopes: primary.scopes,
                    project: None,
                    org_grants: Some(grants),
                    catalog_only: false,
                    jwt_subject: Some(sub),
                    client_id,
                    on_behalf_of,
                })
            }
            JwtIssuerKind::Workload => {
                check_bound_claims(&cfg.bound_claims, &claims)?;
                let agent = claims
                    .get("agent")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty());
                if agent.is_some_and(|a| a.starts_with("turmeric-investigator"))
                    && (!sub.starts_with("task:")
                        || sub.split('/').nth(2) != agent
                        || claims["operation"] != "investigate")
                {
                    return Err(JwtError::Forbidden(
                        "expected investigator task identity".into(),
                    ));
                }
                let (role_str, scope_strs, org_slugs) =
                    match agent.and_then(|a| cfg.agent_grants.get(a)) {
                        Some(override_cfg) => (
                            override_cfg.role.as_str(),
                            override_cfg.scopes.as_slice(),
                            override_cfg.orgs.as_deref().unwrap_or(cfg.orgs.as_slice()),
                        ),
                        None => (
                            cfg.default_role.as_str(),
                            cfg.default_scopes.as_slice(),
                            cfg.orgs.as_slice(),
                        ),
                    };
                let role = Role::from_str(role_str)
                    .map_err(|e| JwtError::Internal(format!("invalid workload role: {e}")))?;
                let scopes: Vec<Scope> = if scope_strs.is_empty() {
                    if role == Role::Viewer {
                        Scope::ALL.into_iter().filter(|s| !s.is_write()).collect()
                    } else {
                        Scope::ALL.to_vec()
                    }
                } else {
                    scope_strs
                        .iter()
                        .map(|s| Scope::from_str(s))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| JwtError::Internal(format!("invalid workload scope: {e}")))?
                };
                let orgs = control
                    .resolve_orgs_by_slugs(org_slugs)
                    .await
                    .map_err(|e| JwtError::Internal(e.to_string()))?;
                if orgs.is_empty() {
                    return Err(JwtError::Forbidden(
                        "no Turmeric organizations configured for this workload".to_owned(),
                    ));
                }
                let actor = Actor::Workload(sub.clone());
                let grants: Vec<OrgGrant> = orgs
                    .into_iter()
                    .map(|org| OrgGrant {
                        org_id: org.id,
                        actor: actor.clone(),
                        role,
                        scopes: scopes.clone(),
                    })
                    .collect();
                let primary = grants[0].clone();
                Ok(Principal {
                    org: primary.org_id,
                    actor: primary.actor,
                    role: primary.role,
                    scopes: primary.scopes,
                    project: None,
                    org_grants: Some(grants),
                    catalog_only: false,
                    jwt_subject: Some(sub),
                    client_id,
                    on_behalf_of,
                })
            }
        }
    }
}

/// Verifies an asymmetric OIDC / Kubernetes ServiceAccount Bearer JWT against
/// a single expected issuer, audience, and exact subject (keyless internal auth).
pub async fn verify_service_jwt(
    jwks: &JwksCache,
    http: &reqwest::Client,
    token: &str,
    expected_issuer: &str,
    expected_audience: &str,
    expected_subject: &str,
) -> Result<(), Problem> {
    verify_service_jwt_inner(
        jwks,
        http,
        token,
        expected_issuer,
        expected_audience,
        expected_subject,
    )
    .await
    .map_err(JwtError::into_problem)
}

async fn verify_service_jwt_inner(
    jwks: &JwksCache,
    http: &reqwest::Client,
    token: &str,
    expected_issuer: &str,
    expected_audience: &str,
    expected_subject: &str,
) -> Result<(), JwtError> {
    if !looks_like_jwt(token) {
        return Err(JwtError::Unauthorized);
    }
    let header = decode_header(token).map_err(|_| JwtError::Unauthorized)?;
    if !ALLOWED_ALGORITHMS.contains(&header.alg) {
        return Err(JwtError::Unauthorized);
    }

    let unverified = peek_claims(token)?;
    let raw_iss = unverified
        .get("iss")
        .and_then(Value::as_str)
        .ok_or(JwtError::Unauthorized)?;
    let normalized_expected = expected_issuer.trim().trim_end_matches('/');
    if raw_iss.trim_end_matches('/') != normalized_expected {
        return Err(JwtError::Unauthorized);
    }

    let jwk = jwks
        .key_for(http, normalized_expected, header.kid.as_deref())
        .await?;

    if let Some(pinned) = jwk.common.key_algorithm
        && pinned != KeyAlgorithm::from(header.alg)
    {
        return Err(JwtError::Unauthorized);
    }

    let decoding_key = DecodingKey::from_jwk(&jwk).map_err(|_| JwtError::Unauthorized)?;
    let mut validation = Validation::new(header.alg);
    validation.set_issuer(&[raw_iss]);
    validation.set_audience(&[expected_audience]);
    validation.set_required_spec_claims(&["exp", "aud", "iss", "sub"]);
    validation.leeway = 60;

    let verified =
        decode::<Value>(token, &decoding_key, &validation).map_err(|_| JwtError::Unauthorized)?;
    let sub = verified
        .claims
        .get("sub")
        .and_then(Value::as_str)
        .unwrap_or("");
    if sub != expected_subject {
        return Err(JwtError::Forbidden(
            "service account subject is not authorized for edge snapshot".to_owned(),
        ));
    }
    Ok(())
}

/// Returns true if a bearer token has the 3-segment compact JWS shape (`a.b.c`).
pub fn looks_like_jwt(token: &str) -> bool {
    let mut parts = token.split('.');
    let Some(h) = parts.next() else { return false };
    let Some(p) = parts.next() else { return false };
    let Some(s) = parts.next() else { return false };
    parts.next().is_none() && !h.is_empty() && !p.is_empty() && !s.is_empty()
}

fn peek_claims(token: &str) -> Result<Value, JwtError> {
    let mut parts = token.split('.');
    let _header = parts.next().ok_or(JwtError::Unauthorized)?;
    let payload = parts.next().ok_or(JwtError::Unauthorized)?;
    let _sig = parts.next().ok_or(JwtError::Unauthorized)?;
    if parts.next().is_some() {
        return Err(JwtError::Unauthorized);
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .map_err(|_| JwtError::Unauthorized)?;
    serde_json::from_slice(&bytes).map_err(|_| JwtError::Unauthorized)
}

fn check_bound_claims(
    bound_claims: &BTreeMap<String, Vec<String>>,
    claims: &Value,
) -> Result<(), JwtError> {
    for (claim, allowed) in bound_claims {
        let Some(actual) = claims.get(claim) else {
            return Err(JwtError::Forbidden(format!(
                "token is missing required claim {claim:?}"
            )));
        };
        if !claim_value_matches(actual, allowed) {
            return Err(JwtError::Forbidden(format!(
                "token claim {claim:?} is not authorized for this issuer"
            )));
        }
    }
    Ok(())
}

fn claim_value_matches(actual: &Value, allowed: &[String]) -> bool {
    match actual {
        Value::String(s) => allowed.iter().any(|a| a == s),
        Value::Bool(b) => {
            let canonical = if *b { "true" } else { "false" };
            allowed.iter().any(|a| a == canonical)
        }
        Value::Number(n) => {
            let canonical = n
                .as_i64()
                .map(|v| v.to_string())
                .or_else(|| n.as_u64().map(|v| v.to_string()));
            canonical.is_some_and(|s| allowed.iter().any(|a| a == &s))
        }
        Value::Null | Value::Array(_) | Value::Object(_) => false,
    }
}

/// Extracts the root `sub` of an RFC 8693 `act` chain (`{sub, act: {sub, ...}}`).
fn act_root(claims: &Value) -> Option<String> {
    let mut actor = claims.get("act").filter(|act| act.is_object())?;
    while let Some(next) = actor.get("act").filter(|act| act.is_object()) {
        actor = next;
    }
    actor.get("sub").and_then(Value::as_str).map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn act_root_walks_nested_chain() {
        let claims = serde_json::json!({
            "sub": "agent:personal/personal/orion",
            "act": {
                "sub": "agent:personal/personal/coordinator",
                "act": { "sub": "21cf4e0e-4bcb-4f28-8509-65e91410136f" }
            }
        });
        assert_eq!(
            act_root(&claims).as_deref(),
            Some("21cf4e0e-4bcb-4f28-8509-65e91410136f")
        );
        assert_eq!(act_root(&serde_json::json!({"sub": "x"})), None);
    }

    #[test]
    fn looks_like_jwt_distinguishes_db_tokens() {
        assert!(looks_like_jwt("aaa.bbb.ccc"));
        assert!(!looks_like_jwt(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        ));
        assert!(!looks_like_jwt("a.b"));
        assert!(!looks_like_jwt("a.b.c.d"));
        assert!(!looks_like_jwt("a..c"));
    }

    fn test_issuer_config(bound_claims: BTreeMap<String, Vec<String>>) -> JwtIssuerConfig {
        JwtIssuerConfig {
            issuer: "https://gitlab.home.shdr.ch".to_owned(),
            audience: "turmeric".to_owned(),
            kind: JwtIssuerKind::Workload,
            clients: Vec::new(),
            catalog_service_accounts: Vec::new(),
            orgs: vec!["seven30".to_owned()],
            default_role: "admin".to_owned(),
            default_scopes: vec!["projects:read".to_owned()],
            agent_grants: BTreeMap::new(),
            bound_claims,
        }
    }

    #[test]
    fn bound_claims_validate_rejects_empty_entries() {
        let valid = BTreeMap::from([("project_path".to_owned(), vec!["seven30/infra".to_owned()])]);
        assert!(test_issuer_config(valid).validate().is_ok());
        assert!(test_issuer_config(BTreeMap::new()).validate().is_ok());

        let empty_key = BTreeMap::from([("  ".to_owned(), vec!["ok".to_owned()])]);
        assert!(test_issuer_config(empty_key).validate().is_err());

        let empty_list = BTreeMap::from([("project_path".to_owned(), Vec::new())]);
        assert!(test_issuer_config(empty_list).validate().is_err());

        let empty_value = BTreeMap::from([("project_path".to_owned(), vec!["".to_owned()])]);
        assert!(test_issuer_config(empty_value).validate().is_err());

        let blank_value = BTreeMap::from([("project_path".to_owned(), vec!["   ".to_owned()])]);
        assert!(test_issuer_config(blank_value).validate().is_err());
    }

    #[test]
    fn bound_claims_enforces_exact_match_and_canonical_scalars() {
        // Empty bound_claims imposes no restriction (backwards compatible).
        assert!(check_bound_claims(&BTreeMap::new(), &serde_json::json!({})).is_ok());

        let rules = BTreeMap::from([
            (
                "project_path".to_owned(),
                vec!["seven30/infra".to_owned(), "seven30/web".to_owned()],
            ),
            ("ref_protected".to_owned(), vec!["true".to_owned()]),
            ("project_id".to_owned(), vec!["42".to_owned()]),
        ]);

        // All keys matching with bool true and integer 42 passes.
        let ok_bool = serde_json::json!({
            "sub": "project_path:seven30/infra:ref_type:branch:ref:main",
            "project_path": "seven30/infra",
            "ref_protected": true,
            "project_id": 42,
        });
        assert!(check_bound_claims(&rules, &ok_bool).is_ok());

        // String "true" and second allowlist entry also match.
        let ok_str = serde_json::json!({
            "project_path": "seven30/web",
            "ref_protected": "true",
            "project_id": "42",
        });
        assert!(check_bound_claims(&rules, &ok_str).is_ok());

        // Missing claim is rejected with Forbidden.
        let missing = serde_json::json!({
            "project_path": "seven30/infra",
            "project_id": 42,
        });
        assert!(matches!(
            check_bound_claims(&rules, &missing),
            Err(JwtError::Forbidden(_))
        ));

        // Mismatched claim is rejected with Forbidden.
        let mismatched = serde_json::json!({
            "project_path": "seven30/other",
            "ref_protected": true,
            "project_id": 42,
        });
        assert!(matches!(
            check_bound_claims(&rules, &mismatched),
            Err(JwtError::Forbidden(_))
        ));

        // Bool false does not match "true".
        let false_bool = serde_json::json!({
            "project_path": "seven30/infra",
            "ref_protected": false,
            "project_id": 42,
        });
        assert!(matches!(
            check_bound_claims(&rules, &false_bool),
            Err(JwtError::Forbidden(_))
        ));

        // Arrays, objects, null, and floats are rejected.
        for bad_val in [
            serde_json::json!(["seven30/infra"]),
            serde_json::json!({"path": "seven30/infra"}),
            serde_json::Value::Null,
            serde_json::json!(42.5),
        ] {
            let single =
                BTreeMap::from([("project_path".to_owned(), vec!["seven30/infra".to_owned()])]);
            let claims = serde_json::json!({ "project_path": bad_val });
            assert!(
                matches!(
                    check_bound_claims(&single, &claims),
                    Err(JwtError::Forbidden(_))
                ),
                "expected {bad_val} to be rejected"
            );
        }

        // One matching and one mismatching key fails closed.
        let partial_rules = BTreeMap::from([
            ("a".to_owned(), vec!["yes".to_owned()]),
            ("b".to_owned(), vec!["yes".to_owned()]),
        ]);
        assert!(matches!(
            check_bound_claims(&partial_rules, &serde_json::json!({"a": "yes", "b": "no"})),
            Err(JwtError::Forbidden(_))
        ));

        // Bool false matches "false" canonically.
        let false_rule = BTreeMap::from([("ref_protected".to_owned(), vec!["false".to_owned()])]);
        assert!(
            check_bound_claims(&false_rule, &serde_json::json!({"ref_protected": false})).is_ok()
        );
    }
}
