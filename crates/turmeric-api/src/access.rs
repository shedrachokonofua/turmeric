//! Authorization for legacy paths whose project identifier is the ClickHouse id.
use axum::Extension;
use turmeric_control::{AuditDetails, Principal, Project, ProjectAudit, Role, Scope};

use crate::{AppState, Problem};

/// Resolves an authorized project for a path identifier. The static
/// configuration accepts only its own id; with control, a missing row or a
/// pinned/tenant mismatch is 404, and a missing scope or role is 403.
pub(crate) async fn project(
    state: &AppState,
    principal: Option<&Extension<Principal>>,
    ch_project: &str,
    role: Role,
    scope: Scope,
) -> Result<Option<Project>, Problem> {
    let Some(control) = &state.edge.control else {
        return if ch_project == state.project_id.as_ref() {
            Ok(None)
        } else {
            Err(Problem::forbidden())
        };
    };
    let principal = &principal.ok_or_else(Problem::unauthorized)?.0;
    let project = control
        .resolve_ch_project(ch_project, principal, role, scope)
        .await?;
    Ok(Some(project))
}

/// The project an events query binds. A token pinned to a project uses that
/// project; an org-scoped token must name one, because the legacy `{project}`
/// path segment is absent on these routes.
pub(crate) async fn events_project(
    state: &AppState,
    principal: Option<&Extension<Principal>>,
    requested: Option<&str>,
) -> Result<String, Problem> {
    let Some(control) = &state.edge.control else {
        return Ok(state.project_id.to_string());
    };
    let principal = &principal.ok_or_else(Problem::unauthorized)?.0;
    let project = match requested {
        Some(ch_project) => {
            control
                .resolve_ch_project(ch_project, principal, Role::Viewer, Scope::EventsRead)
                .await?
        }
        None => match principal.project {
            Some(id) => {
                control
                    .resolve_project(id, principal, Role::Viewer, Scope::EventsRead)
                    .await?
            }
            None => return Err(Problem::bad_request("project is required")),
        },
    };
    Ok(project.ch_project_id)
}

/// Starts the audit transaction for a project object mutation outside
/// Postgres. Static mode has no audit and returns `None`.
pub(crate) async fn begin_audit<'a>(
    state: &'a AppState,
    project: Option<&Project>,
    principal: Option<&Extension<Principal>>,
    details: AuditDetails,
) -> Result<Option<ProjectAudit<'a>>, Problem> {
    match (&state.edge.control, project, principal) {
        (Some(control), Some(project), Some(Extension(principal))) => Ok(Some(
            control
                .begin_project_audit(project.id, &principal.actor, details)
                .await?,
        )),
        _ => Ok(None),
    }
}

/// Commits the audit row only once its external mutation succeeded.
pub(crate) async fn commit_audit(audit: Option<ProjectAudit<'_>>) -> Result<(), Problem> {
    if let Some(audit) = audit {
        audit.commit().await?;
    }
    Ok(())
}
