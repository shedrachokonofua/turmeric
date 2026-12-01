//! Insight query jobs over HTTP (spec §11). Submission validates and compiles
//! the insight synchronously and queues a job only when that succeeds, so an
//! invalid or unsupported insight never becomes one. The runner in this process
//! executes queued jobs through the same compiler boundary, `compile_resolved`.
//! Cancelling a job records the request; the runner and the orphan drain stop
//! the query.

use axum::{
    Extension, Json, Router,
    extract::{Path, State, rejection::PathRejection},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use bytes::Bytes;
use chrono::Utc;
use serde_json::{Value, json};
use turmeric_control::{NewQueryJob, Principal, QueryJob, QueryJobState, Role, Scope};
use turmeric_query::{
    CompileContext, InsightError, InsightProblem, ResolveError, compile_resolved,
};
use uuid::Uuid;

use crate::{AppState, Problem, problem_document, runner};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/projects/{project}/queries", post(submit))
        .route(
            "/api/v1/projects/{project}/queries/{id}",
            get(read).delete(cancel),
        )
}

/// `POST /api/v1/projects/{project}/queries`. The body is an insight. A document
/// that is malformed, unsupported or refers to an unknown definition is a 400
/// problem and queues nothing. Otherwise the job is queued and the response is
/// 202 with its id and location.
async fn submit(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    body: Bytes,
) -> Result<Response, Problem> {
    let id = params(path)?;
    let control = &state.control;
    let project = control
        .resolve_project(id, &principal, Role::Viewer, Scope::QueryRead)
        .await?;
    let insight = match turmeric_query::parse(&body) {
        Ok(insight) => insight,
        Err(error) => return Ok(insight_problem(&error)),
    };
    let reader = state.read_capability(&project, &principal).await?;
    let details = control.read_project(project.id).await?;
    let now = Utc::now();
    // A hit returns the stored result and does not compile or queue, so
    // ClickHouse is not contacted. The caller's authority is resolved first:
    // an entry admitted under another actor, or under this actor before a
    // binding or policy change, does not match. A mark or authority that
    // cannot be read fails the request rather than serve a result that may
    // be stale or broader.
    if principal.actor.access_subject().is_some() {
        let authority = control
            .resolve_effective_access(&principal, project.id)
            .await
            .map_err(|error| {
                tracing::error!(error = %error, "query cache: access unresolved");
                Problem::internal()
            })?
            .authority;
        if let Some(hit) = cached(
            &state,
            project.id,
            &details.settings.timezone,
            &insight,
            &authority,
            now,
        )
        .await?
        {
            state.metrics.record_query_cache(true);
            return Ok(hit_response(hit));
        }
    }
    state.metrics.record_query_cache(false);
    let context = CompileContext {
        project_id: &project.ch_project_id,
        timezone: &details.settings.timezone,
        now,
        test_account_filters: &details.settings.test_account_filters,
    };
    if let Err(error) = compile_resolved(&reader, &insight, context).await {
        return match error {
            ResolveError::Insight(error) => Ok(insight_problem(&error)),
            ResolveError::ClickHouse(_) => Err(Problem::internal()),
        };
    }
    let stored = serde_json::to_value(&insight).expect("insights serialize");
    let job = control
        .enqueue_query_job(NewQueryJob {
            project_id: project.id,
            principal: principal_label(&principal),
            insight: stored,
        })
        .await?;
    let location = format!("/api/v1/projects/{}/queries/{}", project.id, job.id);
    let mut response = (StatusCode::ACCEPTED, Json(job_json(job))).into_response();
    if let Ok(value) = HeaderValue::from_str(&location) {
        response.headers_mut().insert(header::LOCATION, value);
    }
    Ok(response)
}

/// `GET /api/v1/projects/{project}/queries/{id}`. The body carries the job's
/// state, and its result once it has succeeded. A failed job answers with its
/// stored RFC 9457 problem, under that problem's own status.
async fn read(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<Response, Problem> {
    let (project, id) = params(path)?;
    let control = &state.control;
    control
        .resolve_project(project, &principal, Role::Viewer, Scope::QueryRead)
        .await?;
    let job = control.query_job(project, id).await?;
    job_response(job)
}

/// `DELETE /api/v1/projects/{project}/queries/{id}`. Cancels a queued or running
/// job; cancelling a cancelled job changes nothing. A live attempt's query is
/// killed here, so it stops now rather than at its holder's next heartbeat. The
/// orphan drain still confirms the kill before the job's slot is released.
async fn cancel(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<Response, Problem> {
    let (project, id) = params(path)?;
    let control = &state.control;
    control
        .resolve_project(project, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let job = control.cancel_query_job(project, id).await?;
    if let Some(query_id) = &job.orphan_query_id {
        runner::kill_on(&state.clickhouse, query_id).await;
    }
    Ok(StatusCode::NO_CONTENT.into_response())
}

fn params<T>(path: Result<Path<T>, PathRejection>) -> Result<T, Problem> {
    path.map(|Path(value)| value)
        .map_err(|error| Problem::bad_request(error.body_text()))
}

/// The 400 response for an insight the compiler refuses. The body is the
/// insight problem, whose `type` names the rule that failed.
fn insight_problem(error: &InsightError) -> Response {
    problem_document(
        StatusCode::BAD_REQUEST,
        InsightProblem::from(error).to_body(),
    )
}

/// Who asked, in the `kind:id` form the audit log uses for actors.
fn principal_label(principal: &Principal) -> String {
    format!("{}:{}", principal.actor.kind(), principal.actor.id())
}

fn job_response(job: QueryJob) -> Result<Response, Problem> {
    if job.state != QueryJobState::Failed {
        return Ok(Json(job_json(job)).into_response());
    }
    let problem = job.error.ok_or_else(Problem::internal)?;
    let status = problem
        .get("status")
        .and_then(Value::as_u64)
        .and_then(|code| u16::try_from(code).ok())
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    Ok(problem_document(status, problem))
}

/// The job envelope. `result` is present exactly when the job succeeded. It
/// never carries the lease, the query ids or the principal.
fn job_json(job: QueryJob) -> Value {
    let mut body = json!({
        "id": job.id,
        "state": job.state.as_str(),
        "created_at": job.created_at,
        "started_at": job.started_at,
        "finished_at": job.finished_at,
    });
    if job.state == QueryJobState::Succeeded {
        body["cache"] = json!("miss");
    }
    if let Some(result) = job.result {
        body["result"] = result;
    }
    body
}

/// The stored result for this insight, when the project's data mark still
/// matches the entry and `authority` is the one it was admitted under.
/// `Ok(None)` is a miss, including versions that cannot be read: the caller
/// then compiles and queues. A data mark that cannot be read fails the
/// request rather than serve a result that may be stale.
async fn cached(
    state: &crate::AppState,
    project: Uuid,
    timezone: &str,
    insight: &turmeric_query::Insight,
    authority: &turmeric_query::Authority,
    now: chrono::DateTime<Utc>,
) -> Result<Option<Value>, Problem> {
    let marks = state.control.data_marks(project).await.map_err(|error| {
        tracing::error!(error = %error, "query cache: data mark unread");
        Problem::internal()
    })?;
    let key = cache_key_for(state, project, timezone, insight, authority, marks, now).await;
    let key = match key {
        Ok(key) => key,
        Err(error) => {
            tracing::warn!(error = %error, "query cache: definition versions unread");
            return Ok(None);
        }
    };
    Ok(match state.query_cache.get(&key, marks) {
        crate::query_cache::Lookup::Hit(result) => Some(result),
        crate::query_cache::Lookup::Miss => None,
    })
}

async fn cache_key_for(
    state: &crate::AppState,
    project: Uuid,
    timezone: &str,
    insight: &turmeric_query::Insight,
    authority: &turmeric_query::Authority,
    marks: turmeric_control::DataMarks,
    now: chrono::DateTime<Utc>,
) -> Result<turmeric_query::CacheKey, turmeric_control::Error> {
    let references = turmeric_query::References::of_insight(insight, &[]).unwrap_or_default();
    let virtual_events = references
        .virtual_events
        .iter()
        .cloned()
        .collect::<Vec<_>>();
    let derived = references.derived.iter().cloned().collect::<Vec<_>>();
    let definitions = turmeric_query::DefinitionVersions {
        virtual_events: state
            .control
            .definition_versions(
                project,
                turmeric_control::DefinitionKind::VirtualEvents,
                &virtual_events,
            )
            .await?,
        property_rules: state
            .control
            .definition_versions(
                project,
                turmeric_control::DefinitionKind::PropertyRules,
                &derived,
            )
            .await?,
        lookup_tables: state
            .control
            .definition_versions(
                project,
                turmeric_control::DefinitionKind::LookupTables,
                &derived,
            )
            .await?,
    };
    Ok(crate::query_cache::key_for(
        insight,
        project,
        timezone,
        &definitions,
        authority,
        marks,
        now,
    ))
}

/// A completed result served from the cache. There is no job id: nothing was
/// queued, and ClickHouse was not contacted.
fn hit_response(result: Value) -> Response {
    (
        StatusCode::OK,
        Json(json!({
            "state": "succeeded",
            "cache": "hit",
            "result": result,
        })),
    )
        .into_response()
}
