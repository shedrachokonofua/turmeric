use axum::{
    Extension, Json,
    extract::{Path, State, rejection::PathRejection},
    http::StatusCode,
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use turmeric_control::{Principal, Role, Scope};
use uuid::Uuid;

use crate::{AppState, Problem};

use super::{actor_label, parse_uuid, parse_uuid_pair};

// ============================================================================
// Saved Insights
// ============================================================================

#[derive(Deserialize)]
pub(super) struct SavedInsightBody {
    name: String,
    #[serde(default)]
    description: String,
    kind: String,
    query: Value,
}

pub(super) async fn list_insights(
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

pub(super) async fn create_insight(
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

pub(super) async fn update_insight(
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

pub(super) async fn delete_insight(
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
pub(super) struct DashboardBody {
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default = "default_array")]
    layout: Value,
}

fn default_array() -> Value {
    json!([])
}

pub(super) async fn list_dashboards(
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

pub(super) async fn create_dashboard(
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

pub(super) async fn update_dashboard(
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

pub(super) async fn delete_dashboard(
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
pub(super) struct AnnotationBody {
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

pub(super) async fn list_annotations(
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

pub(super) async fn create_annotation(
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
        .create_annotation(turmeric_control::workspace::NewAnnotation {
            project_id: project.id,
            dashboard_id: body.dashboard_id,
            ts: body.ts.unwrap_or_else(Utc::now),
            title: &body.title,
            body: &body.body,
            kind: &body.kind,
            created_by: &actor_label(&principal),
        })
        .await?;
    Ok((StatusCode::CREATED, Json(json!(created))))
}

pub(super) async fn delete_annotation(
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
pub(super) struct CohortBody {
    name: String,
    #[serde(default)]
    description: String,
    definition: Value,
}

pub(super) async fn list_cohorts(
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

pub(super) async fn create_cohort(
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

pub(super) async fn delete_cohort(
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
