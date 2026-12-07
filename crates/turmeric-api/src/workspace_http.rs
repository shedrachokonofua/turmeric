//! Workspace HTTP routes (Phase 3 & Phase 4):
//! - Saved Insights, Dashboards, Annotations, Cohorts, Alerts + Simulation
//! - AI Scanners/Scouts (direct OpenAI-compatible/LiteLLM, Daimyo, or deterministic fallback)
//!   with PII output gate, budget cap, and calibration ratings
//! - AI "What to watch" prioritized feed + AI Investigator chat
//! - `/api/v1/me` session/principal introspection
//! - Browser OIDC login (`/auth/config`, `/auth/login`, `/auth/callback`, `/auth/logout`)

use std::sync::LazyLock;

use axum::{
    Extension, Json, Router,
    extract::{Path, Query, State, rejection::PathRejection},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Redirect, Response},
    routing::{delete, get, post, put},
};
use base64::Engine as _;
use chrono::{DateTime, Utc};
use regex::Regex;
use serde::Deserialize;
use serde_json::{Value, json};
use turmeric_control::{Principal, Role, Scope};
use turmeric_derive::{analyze_root_cause, build_dossier};
use uuid::Uuid;

use crate::{AppState, Problem, debug};

pub const OIDC_COOKIE_NAME: &str = "turmeric_session";

static EMAIL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b").expect("email regex")
});
static BEARER_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)\b(?:bearer\s+[A-Za-z0-9._~+/=-]{12,}|sk-[A-Za-z0-9]{16,}|ghp_[A-Za-z0-9]{20,})\b",
    )
    .expect("secret regex")
});
static CARD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b(?:\d[ -]*?){13,19}\b").expect("card regex"));

/// PII output gate (spec §15): scrubs emails, bearer/API tokens, and card-like
/// digit runs from AI scanner outputs before storing or returning them.
pub fn scrub_pii(input: &str) -> (String, bool) {
    let s1 = EMAIL_RE.replace_all(input, "[REDACTED_EMAIL]");
    let s2 = BEARER_RE.replace_all(&s1, "[REDACTED_TOKEN]");
    let s3 = CARD_RE.replace_all(&s2, "[REDACTED_NUMBER]");
    let changed = s3.as_ref() != input;
    (s3.into_owned(), changed)
}

/// Protected routes mounted behind `require_bearer` (which also accepts the
/// HTTP-only `turmeric_session` OIDC cookie).
pub fn api_routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/me", get(get_me))
        // Saved insights
        .route(
            "/api/v1/projects/{project}/insights",
            get(list_insights).post(create_insight),
        )
        .route(
            "/api/v1/projects/{project}/insights/{id}",
            put(update_insight).delete(delete_insight),
        )
        // Dashboards
        .route(
            "/api/v1/projects/{project}/dashboards",
            get(list_dashboards).post(create_dashboard),
        )
        .route(
            "/api/v1/projects/{project}/dashboards/{id}",
            put(update_dashboard).delete(delete_dashboard),
        )
        // Annotations
        .route(
            "/api/v1/projects/{project}/annotations",
            get(list_annotations).post(create_annotation),
        )
        .route(
            "/api/v1/projects/{project}/annotations/{id}",
            delete(delete_annotation),
        )
        // Cohorts
        .route(
            "/api/v1/projects/{project}/cohorts",
            get(list_cohorts).post(create_cohort),
        )
        .route(
            "/api/v1/projects/{project}/cohorts/{id}",
            delete(delete_cohort),
        )
        // Alerts
        .route(
            "/api/v1/projects/{project}/alerts",
            get(list_alerts).post(create_alert),
        )
        .route(
            "/api/v1/projects/{project}/alerts/{id}",
            put(update_alert).delete(delete_alert),
        )
        .route(
            "/api/v1/projects/{project}/alerts/{id}/simulate",
            post(simulate_alert),
        )
        .route(
            "/api/v1/projects/{project}/alert-events",
            get(list_alert_events),
        )
        // AI Scanners / Scouts
        .route(
            "/api/v1/projects/{project}/scanners",
            get(list_scanners).post(create_scanner),
        )
        .route(
            "/api/v1/projects/{project}/scanners/{id}",
            delete(delete_scanner),
        )
        .route(
            "/api/v1/projects/{project}/scanners/{id}/run",
            post(run_scanner),
        )
        .route(
            "/api/v1/projects/{project}/scanners/results",
            get(list_scanner_results),
        )
        .route(
            "/api/v1/projects/{project}/scanners/results/{id}/rate",
            post(rate_scanner_result),
        )
        // AI Scanners / Scouts (/ai/scanners OpenAPI aliases)
        .route(
            "/api/v1/projects/{project}/ai/scanners",
            get(list_scanners).post(create_scanner),
        )
        .route(
            "/api/v1/projects/{project}/ai/scanners/{id}",
            delete(delete_scanner),
        )
        .route(
            "/api/v1/projects/{project}/ai/scanners/{id}/run",
            post(run_scanner),
        )
        .route(
            "/api/v1/projects/{project}/ai/scanners/results",
            get(list_scanner_results),
        )
        .route(
            "/api/v1/projects/{project}/ai/scanners/results/{id}/rate",
            post(rate_scanner_result),
        )
        // AI Watch & Investigator
        .route("/api/v1/projects/{project}/ai/watch", get(ai_watch_feed))
        .route(
            "/api/v1/projects/{project}/ai/investigate",
            post(ai_investigate),
        )
}

/// Public browser OIDC routes (not behind `require_bearer`).
pub fn auth_routes() -> Router<AppState> {
    Router::new()
        .route("/auth/config", get(oidc_config))
        .route("/auth/login", get(oidc_login))
        .route("/auth/callback", get(oidc_callback))
        .route("/auth/logout", post(oidc_logout).get(oidc_logout))
}

fn parse_uuid(path: Result<Path<Uuid>, PathRejection>) -> Result<Uuid, Problem> {
    path.map(|Path(id)| id)
        .map_err(|error| Problem::bad_request(error.body_text()))
}

fn parse_uuid_pair(
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<(Uuid, Uuid), Problem> {
    path.map(|Path(pair)| pair)
        .map_err(|error| Problem::bad_request(error.body_text()))
}

pub(crate) fn actor_label_for_org(principal: &Principal, org_id: Uuid) -> String {
    match principal.actor_for_org(org_id) {
        turmeric_control::Actor::Platform => "platform".to_owned(),
        turmeric_control::Actor::Member(id) => format!("member:{id}"),
        turmeric_control::Actor::ServiceAccount(id) => format!("service-account:{id}"),
        turmeric_control::Actor::Workload(subject) => format!("workload:{subject}"),
    }
}

fn actor_label(principal: &Principal) -> String {
    match &principal.actor {
        turmeric_control::Actor::Platform => "platform".to_owned(),
        turmeric_control::Actor::Member(id) => format!("member:{id}"),
        turmeric_control::Actor::ServiceAccount(id) => format!("service-account:{id}"),
        turmeric_control::Actor::Workload(subject) => format!("workload:{subject}"),
    }
}

/// Extract the opaque browser session cookie if present on `Cookie` header.
pub(crate) fn extract_session_cookie(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in raw.split(';') {
        let trimmed = part.trim();
        if let Some(val) = trimmed.strip_prefix(&format!("{OIDC_COOKIE_NAME}="))
            && !val.is_empty()
        {
            return Some(val.to_owned());
        }
    }
    None
}

// ============================================================================
// /api/v1/me
// ============================================================================

async fn get_me(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
) -> Result<Json<Value>, Problem> {
    let projects = state
        .control
        .list_projects(principal.org, &principal)
        .await
        .unwrap_or_default();
    let project_list: Vec<Value> = projects
        .into_iter()
        .map(|p| {
            json!({
                "id": p.id,
                "org_id": p.org_id,
                "slug": p.slug,
                "name": p.name,
                "ch_project_id": p.ch_project_id,
            })
        })
        .collect();
    Ok(Json(json!({
        "org_id": principal.org,
        "actor": actor_label(&principal),
        "role": principal.role.as_str(),
        "projects": project_list,
    })))
}

// ============================================================================
// Saved Insights
// ============================================================================

#[derive(Deserialize)]
struct SavedInsightBody {
    name: String,
    #[serde(default)]
    description: String,
    kind: String,
    query: Value,
}

async fn list_insights(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Viewer, Scope::QueryRead)
        .await?;
    let insights = state.control.list_saved_insights(project.id).await?;
    Ok(Json(json!({ "insights": insights })))
}

async fn create_insight(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Json(body): Json<SavedInsightBody>,
) -> Result<(StatusCode, Json<Value>), Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let created = state
        .control
        .create_saved_insight(
            project.id,
            &body.name,
            &body.description,
            &body.kind,
            body.query,
            &actor_label(&principal),
        )
        .await?;
    Ok((StatusCode::CREATED, Json(json!(created))))
}

async fn update_insight(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
    Json(body): Json<SavedInsightBody>,
) -> Result<Json<Value>, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let updated = state
        .control
        .update_saved_insight(
            project.id,
            id,
            &body.name,
            &body.description,
            &body.kind,
            body.query,
        )
        .await?;
    Ok(Json(json!(updated)))
}

async fn delete_insight(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<StatusCode, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    state.control.delete_saved_insight(project.id, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

// ============================================================================
// Dashboards & Annotations
// ============================================================================

#[derive(Deserialize)]
struct DashboardBody {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default = "default_array")]
    layout: Value,
}

fn default_array() -> Value {
    json!([])
}

async fn list_dashboards(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Viewer, Scope::QueryRead)
        .await?;
    let dashboards = state.control.list_dashboards(project.id).await?;
    Ok(Json(json!({ "dashboards": dashboards })))
}

async fn create_dashboard(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Json(body): Json<DashboardBody>,
) -> Result<(StatusCode, Json<Value>), Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let created = state
        .control
        .create_dashboard(
            project.id,
            &body.name,
            &body.description,
            body.layout,
            &actor_label(&principal),
        )
        .await?;
    Ok((StatusCode::CREATED, Json(json!(created))))
}

async fn update_dashboard(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
    Json(body): Json<DashboardBody>,
) -> Result<Json<Value>, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let updated = state
        .control
        .update_dashboard(project.id, id, &body.name, &body.description, body.layout)
        .await?;
    Ok(Json(json!(updated)))
}

async fn delete_dashboard(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<StatusCode, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    state.control.delete_dashboard(project.id, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct AnnotationBody {
    dashboard_id: Option<Uuid>,
    ts: Option<DateTime<Utc>>,
    title: String,
    #[serde(default)]
    body: String,
    #[serde(default = "default_manual")]
    kind: String,
}

fn default_manual() -> String {
    "manual".to_owned()
}

async fn list_annotations(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Viewer, Scope::QueryRead)
        .await?;
    let annotations = state.control.list_annotations(project.id).await?;
    Ok(Json(json!({ "annotations": annotations })))
}

async fn create_annotation(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Json(body): Json<AnnotationBody>,
) -> Result<(StatusCode, Json<Value>), Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let created = state
        .control
        .create_annotation(
            project.id,
            body.dashboard_id,
            body.ts.unwrap_or_else(Utc::now),
            &body.title,
            &body.body,
            &body.kind,
            &actor_label(&principal),
        )
        .await?;
    Ok((StatusCode::CREATED, Json(json!(created))))
}

async fn delete_annotation(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<StatusCode, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    state.control.delete_annotation(project.id, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

// ============================================================================
// Cohorts
// ============================================================================

#[derive(Deserialize)]
struct CohortBody {
    name: String,
    #[serde(default)]
    description: String,
    definition: Value,
}

async fn list_cohorts(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Viewer, Scope::QueryRead)
        .await?;
    let cohorts = state.control.list_cohorts(project.id).await?;
    Ok(Json(json!({ "cohorts": cohorts })))
}

async fn create_cohort(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Json(body): Json<CohortBody>,
) -> Result<(StatusCode, Json<Value>), Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let created = state
        .control
        .create_cohort(
            project.id,
            &body.name,
            &body.description,
            body.definition,
            &actor_label(&principal),
        )
        .await?;
    Ok((StatusCode::CREATED, Json(json!(created))))
}

async fn delete_cohort(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<StatusCode, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    state.control.delete_cohort(project.id, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

// ============================================================================
// Alerts & History Simulation
// ============================================================================

#[derive(Deserialize)]
struct AlertBody {
    name: String,
    #[serde(default = "default_alert_kind")]
    kind: String,
    config: Value,
    #[serde(default)]
    webhook_url: String,
    #[serde(default = "default_true")]
    enabled: bool,
}

fn default_alert_kind() -> String {
    "error_spike".to_owned()
}
fn default_true() -> bool {
    true
}

async fn list_alerts(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Viewer, Scope::QueryRead)
        .await?;
    let alerts = state.control.list_alerts(project.id).await?;
    Ok(Json(json!({ "alerts": alerts })))
}

async fn create_alert(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Json(body): Json<AlertBody>,
) -> Result<(StatusCode, Json<Value>), Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let created = state
        .control
        .create_alert(
            project.id,
            &body.name,
            &body.kind,
            body.config,
            &body.webhook_url,
            body.enabled,
        )
        .await?;
    Ok((StatusCode::CREATED, Json(json!(created))))
}

async fn update_alert(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
    Json(body): Json<AlertBody>,
) -> Result<Json<Value>, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let updated = state
        .control
        .update_alert(
            project.id,
            id,
            &body.name,
            body.config,
            &body.webhook_url,
            body.enabled,
        )
        .await?;
    Ok(Json(json!(updated)))
}

async fn delete_alert(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<StatusCode, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    state.control.delete_alert(project.id, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn list_alert_events(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Viewer, Scope::QueryRead)
        .await?;
    let events = state.control.list_alert_events(project.id).await?;
    Ok(Json(json!({ "events": events })))
}

pub(crate) async fn run_simulate_alert(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    id: Uuid,
) -> Result<Value, Problem> {
    let project = state
        .control
        .resolve_project(project_id, principal, Role::Viewer, Scope::QueryRead)
        .await?;
    let alert = state.control.get_alert(project.id, id).await?;
    let threshold = alert
        .config
        .get("threshold")
        .and_then(Value::as_f64)
        .unwrap_or(5.0);

    let (observed, would_fire, detail) = match alert.kind.as_str() {
        "error_spike" => {
            let errors = debug::query_errors(
                state,
                principal,
                project.id,
                &debug::ErrorsFilter {
                    limit: Some(50),
                    ..Default::default()
                },
            )
            .await?;
            let total: u64 = errors.iter().map(|e| e.count).sum();
            (
                total as f64,
                (total as f64) >= threshold,
                format!(
                    "Observed {total} errors across {} issues in last 7d (threshold {threshold})",
                    errors.len()
                ),
            )
        }
        "frustration_spike" => {
            let sessions = debug::query_sessions(
                state,
                principal,
                project.id,
                &debug::SessionsFilter {
                    min_frustration: Some(threshold as u64),
                    limit: Some(50),
                    ..Default::default()
                },
            )
            .await?;
            (
                sessions.len() as f64,
                !sessions.is_empty(),
                format!(
                    "{} frustrated sessions >= score {threshold} in last 7d",
                    sessions.len()
                ),
            )
        }
        _ => {
            let cmp = debug::query_release_compare(
                state,
                principal,
                project.id,
                &debug::ReleaseCompareQuery::default(),
            )
            .await?;
            (
                cmp.new_or_spiking_errors.len() as f64,
                cmp.regressed,
                format!(
                    "Crash-free {:.1}% -> {:.1}%, {} new/spiking errors",
                    cmp.crash_free_before * 100.0,
                    cmp.crash_free_after * 100.0,
                    cmp.new_or_spiking_errors.len()
                ),
            )
        }
    };

    Ok(json!({
        "alert_id": alert.id,
        "name": alert.name,
        "kind": alert.kind,
        "threshold": threshold,
        "observed": observed,
        "would_fire": would_fire,
        "detail": detail,
    }))
}

async fn simulate_alert(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    Ok(Json(
        run_simulate_alert(&state, &principal, project_id, id).await?,
    ))
}

// ============================================================================
// AI Scanners / Scouts, Watch Feed & Investigator (Phase 4)
// ============================================================================

#[derive(Deserialize)]
struct ScannerBody {
    name: String,
    kind: String,
    #[serde(default)]
    prompt: String,
    #[serde(default = "default_direct")]
    executor: String,
    #[serde(default)]
    model: String,
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default = "default_one")]
    sample_rate: f64,
    #[serde(default = "default_budget")]
    max_budget_cents: i32,
}

fn default_direct() -> String {
    "direct".to_owned()
}
fn default_one() -> f64 {
    1.0
}
fn default_budget() -> i32 {
    500
}

async fn list_scanners(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Viewer, Scope::EventsRead)
        .await?;
    let scanners = state.control.list_scanners(project.id).await?;
    Ok(Json(json!({ "scanners": scanners })))
}

async fn create_scanner(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Json(body): Json<ScannerBody>,
) -> Result<(StatusCode, Json<Value>), Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let created = state
        .control
        .create_scanner(
            project.id,
            &body.name,
            &body.kind,
            &body.prompt,
            &body.executor,
            &body.model,
            body.enabled,
            body.sample_rate,
            body.max_budget_cents,
        )
        .await?;
    Ok((StatusCode::CREATED, Json(json!(created))))
}

async fn delete_scanner(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<StatusCode, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    state.control.delete_scanner(project.id, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
struct RunScannerBody {
    session_id: Option<String>,
    limit: Option<u64>,
}

async fn call_llm_chat(
    system_prompt: &str,
    user_prompt: &str,
    model_override: &str,
) -> Option<String> {
    let base_url = std::env::var("TURMERIC_LLM_URL").ok()?;
    if base_url.trim().is_empty() {
        return None;
    }
    let api_key = std::env::var("TURMERIC_LLM_API_KEY").unwrap_or_default();
    let model = if !model_override.is_empty() {
        model_override.to_owned()
    } else {
        std::env::var("TURMERIC_LLM_MODEL").unwrap_or_else(|_| "gpt-4o-mini".to_owned())
    };
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .ok()?;
    let mut req = client
        .post(format!(
            "{}/v1/chat/completions",
            base_url.trim_end_matches('/')
        ))
        .json(&json!({
            "model": model,
            "temperature": 0.2,
            "messages": [
                { "role": "system", "content": system_prompt },
                { "role": "user", "content": user_prompt }
            ]
        }));
    if !api_key.is_empty() {
        req = req.bearer_auth(api_key);
    }
    let resp = req.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let body: Value = resp.json().await.ok()?;
    body["choices"][0]["message"]["content"]
        .as_str()
        .map(str::to_owned)
}

pub(crate) async fn execute_scanner(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    scanner_id: Uuid,
    session_id: Option<&str>,
    limit: Option<u64>,
) -> Result<Value, Problem> {
    let project = state
        .control
        .resolve_project(project_id, principal, Role::Member, Scope::QueryWrite)
        .await?;
    let scanner = state.control.get_scanner(project.id, scanner_id).await?;

    let session_ids: Vec<String> = if let Some(sid) = session_id.filter(|s| !s.is_empty()) {
        vec![sid.to_owned()]
    } else {
        let sessions = debug::query_sessions(
            state,
            principal,
            project.id,
            &debug::SessionsFilter {
                limit: Some(limit.unwrap_or(5).clamp(1, 20)),
                ..Default::default()
            },
        )
        .await?;
        sessions.into_iter().map(|s| s.session_id).collect()
    };

    let mut results = Vec::new();
    let mut spent_cents: i32 = 0;

    for sid in session_ids {
        if scanner.max_budget_cents > 0 && spent_cents >= scanner.max_budget_cents {
            break;
        }
        let Ok(bundle) = debug::load_session_bundle(state, principal, project.id, &sid).await
        else {
            continue;
        };
        let dossier = build_dossier(&bundle);
        let root_cause = analyze_root_cause(&bundle);

        let system_prompt = format!(
            "You are a Turmeric {} AI session scanner. Analyze this session dossier concisely and cite exact errors, failed HTTP calls, and frustration signals. Never output personal emails, passwords, or secrets. {}",
            scanner.kind, scanner.prompt
        );

        let (raw_title, raw_summary, score, severity, cost_cents) = if let Some(llm_text) =
            call_llm_chat(&system_prompt, &dossier.markdown, &scanner.model).await
        {
            let first_line = llm_text
                .lines()
                .find(|l| !l.trim().is_empty())
                .unwrap_or("AI Scanner Finding")
                .trim_start_matches('#')
                .trim()
                .chars()
                .take(120)
                .collect::<String>();
            let score = (bundle.summary.notability as f64) / 100.0;
            let sev = if bundle.summary.error_count > 0 || bundle.summary.network_error_count > 0 {
                "high"
            } else if bundle.summary.frustration_score >= 25 {
                "medium"
            } else {
                "info"
            };
            (first_line, llm_text, score, sev, 1)
        } else {
            let score = (bundle.summary.notability as f64) / 100.0;
            let (title, summary, sev) = if let Some(top) = root_cause.findings.first() {
                (
                    top.summary.chars().take(120).collect::<String>(),
                    format!(
                        "Root-cause finding (confidence {:.0}%): {}. Session had {} errors, {} failed network calls, frustration {}/100.",
                        top.confidence * 100.0,
                        top.summary,
                        bundle.summary.error_count,
                        bundle.summary.network_error_count,
                        bundle.summary.frustration_score
                    ),
                    "high",
                )
            } else if bundle.summary.error_count > 0 || bundle.summary.network_error_count > 0 {
                (
                    format!(
                        "Session {sid}: {} JS errors, {} network errors",
                        bundle.summary.error_count, bundle.summary.network_error_count
                    ),
                    format!(
                        "Observed {} JS errors and {} failed requests between {} and {} (frustration {}/100).",
                        bundle.summary.error_count,
                        bundle.summary.network_error_count,
                        bundle.summary.entry_url,
                        bundle.summary.exit_url,
                        bundle.summary.frustration_score
                    ),
                    "medium",
                )
            } else {
                (
                    format!(
                        "Healthy session {sid} ({} events)",
                        bundle.summary.event_count
                    ),
                    format!(
                        "No errors or high frustration detected across {} pageviews and {} events.",
                        bundle.summary.pageview_count, bundle.summary.event_count
                    ),
                    "info",
                )
            };
            (title, summary, score, sev, 0)
        };

        let (title, t_scrub) = scrub_pii(&raw_title);
        let (summary, s_scrub) = scrub_pii(&raw_summary);
        let evidence = json!({
            "root_cause_findings": root_cause.findings.len(),
            "key_moments": dossier.key_moments.len(),
            "notability": bundle.summary.notability,
            "frustration_score": bundle.summary.frustration_score,
            "executor": scanner.executor,
        });
        let stored = state
            .control
            .insert_scanner_result(
                scanner.id,
                project.id,
                &sid,
                score,
                severity,
                &title,
                &summary,
                evidence,
                t_scrub || s_scrub,
                cost_cents,
            )
            .await?;
        spent_cents += cost_cents;
        results.push(stored);
    }

    Ok(json!({ "results": results, "spent_cents": spent_cents }))
}

async fn run_scanner(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
    body: Option<Json<RunScannerBody>>,
) -> Result<Json<Value>, Problem> {
    let (project_id, scanner_id) = parse_uuid_pair(path)?;
    let opts = body.map(|Json(b)| b).unwrap_or_default();
    Ok(Json(
        execute_scanner(
            &state,
            &principal,
            project_id,
            scanner_id,
            opts.session_id.as_deref(),
            opts.limit,
        )
        .await?,
    ))
}

async fn list_scanner_results(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Viewer, Scope::EventsRead)
        .await?;
    let results = state.control.list_scanner_results(project.id, 100).await?;
    Ok(Json(json!({ "results": results })))
}

#[derive(Deserialize)]
struct RateBody {
    rating: String,
}

async fn rate_scanner_result(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
    Json(body): Json<RateBody>,
) -> Result<Json<Value>, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let updated = state
        .control
        .rate_scanner_result(project.id, id, &body.rating)
        .await?;
    Ok(Json(json!(updated)))
}

pub(crate) async fn build_ai_watch_feed(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
) -> Result<Value, Problem> {
    let sessions = debug::query_sessions(
        state,
        principal,
        project_id,
        &debug::SessionsFilter {
            min_notability: Some(15),
            limit: Some(15),
            ..Default::default()
        },
    )
    .await?;
    let errors = debug::query_errors(
        state,
        principal,
        project_id,
        &debug::ErrorsFilter {
            limit: Some(10),
            ..Default::default()
        },
    )
    .await?;
    let scanner_results = state
        .control
        .list_scanner_results(project_id, 20)
        .await
        .unwrap_or_default();
    Ok(json!({
        "notable_sessions": sessions,
        "top_errors": errors,
        "scanner_findings": scanner_results,
    }))
}

/// "What to watch" prioritized feed combining notable sessions, top errors, and scanner results.
async fn ai_watch_feed(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    Ok(Json(
        build_ai_watch_feed(&state, &principal, project_id).await?,
    ))
}

#[derive(Deserialize)]
struct InvestigateBody {
    question: String,
    session_id: Option<String>,
}

pub(crate) async fn run_ai_investigate(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    question: &str,
    session_id: Option<&str>,
) -> Result<Value, Problem> {
    if question.trim().is_empty() {
        return Err(Problem::bad_request("question is required"));
    }
    state
        .control
        .resolve_project(project_id, principal, Role::Viewer, Scope::EventsRead)
        .await?;

    let mut context_blocks = Vec::new();
    let mut citations = Vec::new();

    if let Some(sid) = session_id.filter(|s| !s.is_empty())
        && let Ok(bundle) = debug::load_session_bundle(state, principal, project_id, sid).await
    {
        let dossier = build_dossier(&bundle);
        let rc = analyze_root_cause(&bundle);
        context_blocks.push(format!("## Session {sid} Dossier\n{}", dossier.markdown));
        context_blocks.push(format!(
            "## Root Cause Findings\n{}",
            serde_json::to_string_pretty(&rc).unwrap_or_default()
        ));
        citations.push(json!({ "kind": "session", "id": sid }));
    }

    let recent_errors = debug::query_errors(
        state,
        principal,
        project_id,
        &debug::ErrorsFilter {
            limit: Some(10),
            ..Default::default()
        },
    )
    .await
    .unwrap_or_default();
    if !recent_errors.is_empty() {
        context_blocks.push(format!(
            "## Top Errors (7d)\n{}",
            serde_json::to_string_pretty(&recent_errors).unwrap_or_default()
        ));
        for e in recent_errors.iter().take(5) {
            citations.push(
                json!({ "kind": "error", "fingerprint": e.fingerprint, "message": e.message }),
            );
        }
    }

    let recent_sessions = debug::query_sessions(
        state,
        principal,
        project_id,
        &debug::SessionsFilter {
            limit: Some(10),
            ..Default::default()
        },
    )
    .await
    .unwrap_or_default();
    if !recent_sessions.is_empty() {
        context_blocks.push(format!(
            "## Recent Sessions (7d)\n{}",
            serde_json::to_string_pretty(&recent_sessions).unwrap_or_default()
        ));
    }

    let context = context_blocks.join("\n\n");
    let system_prompt = "You are Turmeric's Frontend Debugging Investigator. Answer the engineer's question directly using ONLY the telemetry evidence below. Cite session_ids, error fingerprints, HTTP status codes, and trace_ids. Keep it actionable.";
    let user_prompt = format!("Question: {question}\n\nTelemetry Evidence:\n{context}");

    let (answer, mode) = if let Some(llm_reply) =
        call_llm_chat(system_prompt, &user_prompt, "").await
    {
        let (clean, _) = scrub_pii(&llm_reply);
        (clean, "llm")
    } else {
        let mut lines = vec![format!(
            "Deterministic investigation for: \"{}\"",
            question.trim()
        )];
        lines.push(format!(
            "- Analyzed {} recent sessions and {} fingerprinted error groups.",
            recent_sessions.len(),
            recent_errors.len()
        ));
        for e in recent_errors.iter().take(3) {
            lines.push(format!(
                "- Top Error `{}` ({}x across {} sessions): {} — sample session `{}`",
                e.fingerprint, e.count, e.sessions_affected, e.message, e.sample_session_id
            ));
        }
        let frustrated: Vec<_> = recent_sessions
            .iter()
            .filter(|s| s.notability >= 20 || s.error_count > 0 || s.network_error_count > 0)
            .take(3)
            .collect();
        for s in frustrated {
            lines.push(format!(
                "- Notable Session `{}` (notability {}/100, frustration {}/100, {} JS errs, {} net errs) at `{}`",
                s.session_id, s.notability, s.frustration_score, s.error_count, s.network_error_count, s.exit_url
            ));
        }
        lines.push(
            "Tip: Set `TURMERIC_LLM_URL` (e.g. LiteLLM) to enable full generative synthesis, or connect your AI agent to `/mcp`."
                .to_owned(),
        );
        (lines.join("\n"), "deterministic")
    };

    Ok(json!({
        "answer": answer,
        "mode": mode,
        "citations": citations,
    }))
}

async fn ai_investigate(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Json(body): Json<InvestigateBody>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    Ok(Json(
        run_ai_investigate(
            &state,
            &principal,
            project_id,
            &body.question,
            body.session_id.as_deref(),
        )
        .await?,
    ))
}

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

async fn oidc_config() -> Json<Value> {
    let cfg = OidcEnv::from_env();
    Json(json!({
        "oidc_enabled": cfg.is_some(),
        "login_url": cfg.as_ref().map(|_| "/auth/login"),
    }))
}

async fn oidc_login() -> Result<Response, Problem> {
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
struct OidcCallbackQuery {
    code: String,
    state: String,
}

async fn oidc_callback(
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

async fn oidc_logout(State(state): State<AppState>, headers: HeaderMap) -> Response {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pii_output_gate_redacts_emails_tokens_and_cards() {
        let (out, changed) = scrub_pii(
            "User alice@example.com failed with Bearer abcdef1234567890 and card 4111-1111-1111-1111",
        );
        assert!(changed);
        assert!(!out.contains("alice@example.com"));
        assert!(!out.contains("abcdef1234567890"));
        assert!(!out.contains("4111-1111-1111-1111"));
        assert!(out.contains("[REDACTED_EMAIL]"));
        assert!(out.contains("[REDACTED_TOKEN]"));
        assert!(out.contains("[REDACTED_NUMBER]"));
    }
}
