//! `POST` and `GET /api/v1/projects/{project}/erasures` (spec §9, §17).
//!
//! Creating a request resolves nothing itself. It records the subject, the
//! actor and the time event deletes may start, and audits that in the same
//! transaction. The runner in this process shreds replay keys immediately and
//! deletes rows once `delete_after` has passed. A repeated POST for a subject
//! that already has a live request returns that request.

use axum::{
    Extension, Json,
    extract::{
        Path,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use turmeric_control::{Erasure, NewErasure, Principal, Role, Scope};
use uuid::Uuid;

use crate::{AppState, Problem};

pub fn routes() -> axum::Router<AppState> {
    axum::Router::new()
        .route(
            "/api/v1/projects/{project}/erasures",
            axum::routing::post(create),
        )
        .route(
            "/api/v1/projects/{project}/erasures/{id}",
            axum::routing::get(read),
        )
}

#[derive(Deserialize)]
struct CreateBody {
    distinct_id: Option<String>,
    person_id: Option<String>,
    /// Test and operator override. Absent means the project's next off-peak
    /// window. Present means event deletes may start at this instant, which is
    /// how a test shortens the window without waiting for the clock.
    delete_after: Option<DateTime<Utc>>,
}

async fn create(
    axum::extract::State(state): axum::extract::State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    body: Result<Json<CreateBody>, JsonRejection>,
) -> Result<Response, Problem> {
    let project_id = path
        .map_err(|_| Problem::bad_request("project must be a UUID"))?
        .0;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Admin, Scope::ErasureWrite)
        .await?;
    let Json(body) = body.map_err(|error| Problem::bad_request(error.body_text()))?;
    let Some((kind, subject)) =
        crate::erasure::subject_of(body.distinct_id.as_deref(), body.person_id.as_deref())
    else {
        return Err(Problem::bad_request(
            "body must set exactly one of distinct_id or person_id",
        ));
    };
    let delete_after = body.delete_after.unwrap_or_else(|| {
        crate::erasure::next_window(Utc::now(), state.erasure_start, state.erasure_end)
    });
    let (erasure, created) = state
        .control
        .create_erasure(
            NewErasure {
                project_id: project.id,
                principal: principal_label(&principal),
                subject_kind: kind,
                subject,
                delete_after,
            },
            &principal.actor,
        )
        .await?;
    let status = if created {
        StatusCode::ACCEPTED
    } else {
        StatusCode::OK
    };
    let counts = status_counts(&state, &principal, project.id, &erasure.counts).await?;
    Ok((status, Json(erasure_json(&erasure, counts))).into_response())
}

async fn read(
    axum::extract::State(state): axum::extract::State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<Response, Problem> {
    let (project_id, id) = path
        .map_err(|_| Problem::bad_request("project and erasure must be UUIDs"))?
        .0;
    state
        .control
        .resolve_project(project_id, &principal, Role::Admin, Scope::ErasureWrite)
        .await?;
    let erasure = state.control.erasure(project_id, id).await?;
    let counts = status_counts(&state, &principal, project_id, &erasure.counts).await?;
    Ok(Json(erasure_json(&erasure, counts)).into_response())
}

fn principal_label(principal: &Principal) -> String {
    format!("{}:{}", principal.actor.kind(), principal.actor.id())
}

/// The counts the caller may see. A principal whose effective access is
/// restricted (an admin included) gets `None`: the counts are analytics over
/// rows the worker can delete but the caller cannot read, and the operator
/// decision forbids exposing them. A platform token has no assignable subject
/// and is not restricted.
async fn status_counts(
    state: &crate::AppState,
    principal: &Principal,
    project: Uuid,
    counts: &turmeric_control::ErasureCounts,
) -> Result<Option<turmeric_control::ErasureCounts>, Problem> {
    if principal.actor == turmeric_control::Actor::Platform {
        return Ok(Some(counts.clone()));
    }
    let access = state
        .control
        .resolve_effective_access(principal, project)
        .await?;
    Ok(access.is_unrestricted().then_some(counts.clone()))
}

fn erasure_json(erasure: &Erasure, counts: Option<turmeric_control::ErasureCounts>) -> Value {
    let counts = counts.map(|counts| counts.to_json()).unwrap_or(Value::Null);

    json!({
        "id": erasure.id,
        "state": erasure.state.as_str(),
        "phase": erasure.phase.as_str(),
        "subject_kind": erasure.subject_kind.as_str(),
        "delete_after": erasure.delete_after,
        "counts": counts,
        "created_at": erasure.created_at,
        "started_at": erasure.started_at,
        "finished_at": erasure.finished_at,
        "error": erasure.error,
    })
}
