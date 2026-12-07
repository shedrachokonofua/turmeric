//! Definition CRUD shares the API's Principal middleware and Problem mapping.
//! A definition is addressed by kind and name; its UUID is the stable ID an
//! import reads by, so `GET` accepts either (spec §11). `PUT` replaces by name
//! and is idempotent.
use std::collections::BTreeMap;

use axum::{
    Extension, Json, Router,
    extract::{
        Path, State,
        rejection::{JsonRejection, PathRejection},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use serde_json::Value;
use turmeric_control::{
    Control, Definition, DefinitionKind, DefinitionPut, Principal, Reference, Role, Scope,
};
use turmeric_query::DefinitionInput;
use uuid::Uuid;

use crate::iac::{precondition, resource};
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
fn representation(definition: &Definition) -> Result<Value, Problem> {
    serde_json::to_value(definition).map_err(|_| Problem::internal())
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
    let definition = db(&s)
        .definition_by_reference(project, kind, &Reference::parse(&name))
        .await?;
    Ok(resource(
        false,
        None,
        definition.version,
        representation(&definition)?,
    ))
}
/// Creates the definition the path names, or replaces its document. A replay
/// of the stored document reports `200` and writes nothing. Changing an
/// existing definition needs `If-Match`.
async fn put(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    path: Result<Path<(Uuid, DefinitionKind, String)>, PathRejection>,
    headers: HeaderMap,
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
    let rows: BTreeMap<String, Value> = input
        .rows
        .into_iter()
        .map(|(key, value)| {
            (
                key,
                serde_json::to_value(value).expect("filter values serialize"),
            )
        })
        .collect();
    let pre = precondition(&headers)?;
    let reference = Reference::parse(&name);
    let written = db(&s)
        .put_definition(
            project,
            kind,
            &reference,
            DefinitionPut {
                definition,
                rows,
                managed_by: input.managed_by,
            },
            &pre,
            &p.actor,
        )
        .await?;
    let created = written.created();
    let definition = written.into_inner();
    Ok(resource(
        created,
        created.then(|| {
            format!(
                "/api/v1/projects/{project}/definitions/{}/{}",
                kind.as_str(),
                definition.id
            )
        }),
        definition.version,
        representation(&definition)?,
    ))
}
pub(crate) struct PutDefinitionMcp {
    pub project_id: Uuid,
    pub kind: DefinitionKind,
    pub name: String,
    pub input: DefinitionInput,
    pub if_match: Option<String>,
    pub dry_run: bool,
}

pub(crate) async fn put_definition_mcp(
    state: &AppState,
    principal: &Principal,
    req: PutDefinitionMcp,
) -> Result<Value, Problem> {
    let project = state
        .control
        .resolve_project(
            req.project_id,
            principal,
            Role::Member,
            Scope::DefinitionWrite,
        )
        .await?;
    req.input
        .validate(req.kind.as_str())
        .map_err(Problem::bad_request)?;
    let definition =
        serde_json::to_value(&req.input.definition).expect("definition documents serialize");
    let rows: BTreeMap<String, Value> = req
        .input
        .rows
        .into_iter()
        .map(|(key, value)| {
            (
                key,
                serde_json::to_value(value).expect("filter values serialize"),
            )
        })
        .collect();
    if req.dry_run {
        return Ok(serde_json::json!({
            "dry_run": true,
            "valid": true,
            "project_id": project.id,
            "kind": req.kind.as_str(),
            "name": req.name,
            "definition": definition,
            "row_count": rows.len(),
        }));
    }
    let mut headers = HeaderMap::new();
    if let Some(etag) = req
        .if_match
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        && let Ok(val) = axum::http::HeaderValue::from_str(etag)
    {
        headers.insert(axum::http::header::IF_MATCH, val);
    }
    let pre = precondition(&headers)?;
    let reference = Reference::parse(&req.name);
    let actor = principal.actor_for_org(project.org_id);
    let written = state
        .control
        .put_definition(
            project.id,
            req.kind,
            &reference,
            DefinitionPut {
                definition,
                rows,
                managed_by: req.input.managed_by,
            },
            &pre,
            &actor,
        )
        .await?;
    let created = written.created();
    let stored = written.into_inner();
    Ok(serde_json::json!({
        "created": created,
        "etag": format!("\"{}\"", stored.version),
        "definition": representation(&stored)?,
    }))
}

/// Tombstones a definition by name. Needs `If-Match`.
async fn remove(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    path: Result<Path<(Uuid, DefinitionKind, String)>, PathRejection>,
    headers: HeaderMap,
) -> Result<Response, Problem> {
    let (project, kind, name) = params(path)?;
    db(&s)
        .resolve_project(project, &p, Role::Member, Scope::DefinitionWrite)
        .await?;
    let pre = precondition(&headers)?;
    db(&s)
        .delete_definition(project, kind, &Reference::parse(&name), &pre, &p.actor)
        .await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}
