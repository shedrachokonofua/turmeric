use axum::{
    Extension, Json,
    extract::{Path, State, rejection::PathRejection},
    http::StatusCode,
};
use serde::Deserialize;
use serde_json::{Value, json};
use turmeric_control::{Principal, Role, Scope};
use uuid::Uuid;

use crate::{AppState, Problem, debug};

use super::{parse_uuid, parse_uuid_pair};

// ============================================================================
// Alerts & History Simulation
// ============================================================================

#[derive(Deserialize)]
pub(super) struct AlertBody {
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
pub(super) fn default_true() -> bool {
    true
}

pub(super) async fn list_alerts(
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

pub(super) async fn get_alert(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path((project, id)): Path<(Uuid, Uuid)>,
) -> Result<Json<Value>, Problem> {
    state
        .control
        .resolve_project(project, &principal, Role::Viewer, Scope::QueryRead)
        .await?;
    Ok(Json(json!(state.control.get_alert(project, id).await?)))
}
pub(super) async fn create_alert(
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

pub(super) async fn update_alert(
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

pub(super) async fn delete_alert(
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

pub(super) async fn list_alert_events(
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
        "metric_threshold" => {
            let hours = alert.config["window_hours"]
                .as_i64()
                .unwrap_or(1)
                .clamp(1, 720);
            let now = chrono::Utc::now();
            let cmp = debug::query_release_compare(
                state,
                principal,
                project.id,
                &debug::ReleaseCompareQuery {
                    candidate_since: Some((now - chrono::Duration::hours(hours)).to_rfc3339()),
                    candidate_until: Some(now.to_rfc3339()),
                    ..Default::default()
                },
            )
            .await?;
            let w = cmp.after;
            let value = match alert.config["metric"].as_str() {
                Some("error_count") => w.total_errors as f64,
                Some("lcp_p75") => w.p75_lcp_ms,
                Some("avg_frustration") => w.avg_frustration,
                Some("network_errors") => w.network_errors as f64,
                _ => return Err(Problem::bad_request("unsupported metric")),
            };
            let fire = match alert.config["operator"].as_str().unwrap_or("gt") {
                "gt" => value > threshold,
                "gte" => value >= threshold,
                "lt" => value < threshold,
                "lte" => value <= threshold,
                _ => return Err(Problem::bad_request("unsupported operator")),
            };
            (
                value,
                w.sessions > 0 && fire,
                format!("{} sessions over {hours}h", w.sessions),
            )
        }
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
                if cmp.insufficient_data {
                    "insufficient_data".into()
                } else {
                    format!("{} new/spiking errors", cmp.new_or_spiking_errors.len())
                },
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

pub(super) async fn simulate_alert(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    Ok(Json(
        run_simulate_alert(&state, &principal, project_id, id).await?,
    ))
}
