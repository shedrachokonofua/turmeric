//! Definition CRUD shares the API's Principal middleware and Problem mapping.
use std::collections::BTreeMap;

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
use serde::Deserialize;
use serde_json::Value;
use turmeric_control::{Control, DefinitionKind, Principal, Role, Scope};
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
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    definition: Value,
    #[serde(default)]
    rows: BTreeMap<String, Value>,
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
    input: Result<Json<Input>, JsonRejection>,
) -> Result<Response, Problem> {
    let (project, kind, name) = params(path)?;
    db(&s)
        .resolve_project(project, &p, Role::Member, Scope::DefinitionWrite)
        .await?;
    let Json(input) = input.map_err(|e| Problem::bad_request(e.body_text()))?;
    validate_document(kind, &input.definition, &input.rows).map_err(Problem::bad_request)?;
    Ok(Json(
        db(&s)
            .put_definition(project, kind, &name, input.definition, input.rows, &p.actor)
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
fn validate_document(
    kind: DefinitionKind,
    document: &Value,
    rows: &BTreeMap<String, Value>,
) -> std::result::Result<(), String> {
    use turmeric_query::{EndpointPattern, LookupTable, PropertyRule, VirtualEvent};
    fn parse<T: serde::de::DeserializeOwned>(value: &Value) -> std::result::Result<T, String> {
        serde_json::from_value(value.clone()).map_err(|e| e.to_string())
    }
    match kind {
        DefinitionKind::VirtualEvents => parse::<VirtualEvent>(document)?.validate(),
        DefinitionKind::PropertyRules => parse::<PropertyRule>(document)?.expression.validate().map(|_| ()),
        DefinitionKind::LookupTables => parse::<LookupTable>(document)?.validate(rows),
        DefinitionKind::EndpointPatterns => parse::<EndpointPattern>(document).map(|_| ()),
    }
}
