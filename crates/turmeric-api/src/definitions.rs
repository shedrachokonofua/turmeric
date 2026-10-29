//! Definition CRUD shares the API's Principal middleware and Problem mapping.
use axum::{
    Extension, Json, Router,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::get,
};
use turmeric_control::{Control, DefinitionKind, Principal, Role, Scope};
use turmeric_query::DefinitionInput;
use uuid::Uuid;

use crate::{AppState, Problem};

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/projects/{project}/definitions/{kind}", get(list))
        .route(
            "/api/v1/projects/{project}/definitions/{kind}/{name}",
            get(read).put(put).delete(remove),
        )
}
fn db(s: &AppState) -> &Control {
    &s.control
}
fn params<T>(p: Result<Path<T>, PathRejection>) -> Result<T, Problem> {
    p.map(|Path(v)| v)
        .map_err(|e| Problem::bad_request(e.body_text()))
}
async fn list(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    path: Result<Path<(Uuid, DefinitionKind)>, PathRejection>,
) -> Result<Response, Problem> {
    let (project, kind) = params(path)?;
    db(&s)
        .resolve_project(project, &p, Role::Viewer, Scope::DefinitionRead)
        .await?;
    Ok(Json(db(&s).list_definitions(project, kind).await?).into_response())
}
async fn read(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    path: Result<Path<(Uuid, DefinitionKind, String)>, PathRejection>,
) -> Result<Response, Problem> {
    let (project, kind, name) = params(path)?;
    db(&s)
        .resolve_project(project, &p, Role::Viewer, Scope::DefinitionRead)
        .await?;
    Ok(Json(db(&s).read_definition(project, kind, &name).await?).into_response())
}
async fn put(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    path: Result<Path<(Uuid, DefinitionKind, String)>, PathRejection>,
    input: Result<Json<DefinitionInput>, JsonRejection>,
) -> Result<Response, Problem> {
    let (project, kind, name) = params(path)?;
    db(&s)
        .resolve_project(project, &p, Role::Member, Scope::DefinitionWrite)
        .await?;
    let Json(input) = input.map_err(|error| Problem::bad_request(error.body_text()))?;
    input
        .validate(kind.as_str())
        .map_err(Problem::bad_request)?;
    let definition =
        serde_json::to_value(&input.definition).expect("definition documents serialize");
    let rows = input
        .rows
        .into_iter()
        .map(|(key, value)| {
            (
                key,
                serde_json::to_value(value).expect("filter values serialize"),
            )
        })
        .collect();
    Ok(Json(
        db(&s)
            .put_definition(project, kind, &name, definition, rows, &p.actor)
            .await?,
    )
    .into_response())
}
async fn remove(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    path: Result<Path<(Uuid, DefinitionKind, String)>, PathRejection>,
) -> Result<Response, Problem> {
    let (project, kind, name) = params(path)?;
    db(&s)
        .resolve_project(project, &p, Role::Member, Scope::DefinitionWrite)
        .await?;
    db(&s)
        .delete_definition(project, kind, &name, &p.actor)
        .await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}
