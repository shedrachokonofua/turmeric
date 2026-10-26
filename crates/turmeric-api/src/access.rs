//! Authorization for legacy paths whose project identifier is the ClickHouse id.
use axum::Extension;
use turmeric_control::{AuditDetails, Principal, Project, ProjectAudit, Role, Scope};

use crate::{AppState, Problem};

/// Resolve a database project with tenant, pin, role and scope checks.
pub(crate) async fn project(
    state: &AppState,
    principal: Option<&Extension<Principal>>,
    ch_project: &str,
    role: Role,
    scope: Scope,
) -> Result<Option<Project>, Problem> {
    let control = &state.control;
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
    let control = &state.control;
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

/// Start the audit transaction for an external project mutation.
pub(crate) async fn begin_audit<'a>(
    state: &'a AppState,
    project: Option<&Project>,
    principal: Option<&Extension<Principal>>,
    details: AuditDetails,
) -> Result<Option<ProjectAudit<'a>>, Problem> {
    let project = project.ok_or_else(Problem::unauthorized)?;
    let principal = &principal.ok_or_else(Problem::unauthorized)?.0;
    Ok(Some(
        state
            .control
            .begin_project_audit(project.id, &principal.actor, details)
            .await?,
    ))
}

/// Commits the audit row only once its external mutation succeeded.
pub(crate) async fn commit_audit(audit: Option<ProjectAudit<'_>>) -> Result<(), Problem> {
    if let Some(audit) = audit {
        audit.commit().await?;
    }
    Ok(())
}
