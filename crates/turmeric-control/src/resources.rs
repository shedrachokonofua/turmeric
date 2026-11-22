//! Read and resolution operations the control REST surface shares. Mutations
//! live with their resource: orgs in `orgs`, projects in `projects`, identities
//! in `identity`.

use uuid::Uuid;

use crate::orgs::org_row;
use crate::projects::project_row;

use crate::*;

impl Control {
    /// Internal data-plane lookup; not an authorization decision.
    pub async fn ingest_project_id(&self, ch_project_id: &str) -> Result<Option<Uuid>> {
        Ok(
            sqlx::query_scalar("SELECT id FROM projects WHERE ch_project_id = $1")
                .bind(ch_project_id)
                .fetch_optional(&self.pool)
                .await?,
        )
    }

    pub async fn list_orgs(&self, principal: &Principal) -> Result<Vec<Org>> {
        require(principal, Role::Viewer, Scope::ProjectsRead, principal.org)?;
        let rows = sqlx::query(
            "SELECT id, slug, name, version, managed_by, created_at FROM orgs
             WHERE $1 OR id = $2 ORDER BY id",
        )
        .bind(principal.actor == Actor::Platform)
        .bind(principal.org)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(org_row).collect())
    }

    /// Every project in every org, ordered by id. Operator provisioning
    /// (`turmeric bootstrap clickhouse-sync`) iterates this; there is no
    /// principal because the caller is the platform operator, not a request.
    pub async fn all_projects(&self) -> Result<Vec<Project>> {
        let rows = sqlx::query(
            "SELECT id, org_id, slug, name, ch_project_id, version, managed_by, created_at
             FROM projects ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(project_row).collect())
    }

    pub async fn list_projects(&self, org: Uuid, principal: &Principal) -> Result<Vec<Project>> {
        require(principal, Role::Viewer, Scope::ProjectsRead, org)?;
        let rows = sqlx::query(
            "SELECT id, org_id, slug, name, ch_project_id, version, managed_by, created_at
             FROM projects WHERE org_id = $1 AND ($2::uuid IS NULL OR id = $2) ORDER BY id",
        )
        .bind(org)
        .bind(principal.project)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(project_row).collect())
    }

    /// Resolve first, conceal tenant/pin mismatches, then enforce scopes/roles.
    pub async fn resolve_project(
        &self,
        id: Uuid,
        principal: &Principal,
        role: Role,
        scope: Scope,
    ) -> Result<Project> {
        let row = sqlx::query(
            "SELECT id, org_id, slug, name, ch_project_id, version, managed_by, created_at
             FROM projects WHERE id = $1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("project"))?;
        authorize_project(project_row(row), principal, role, scope)
    }

    pub async fn resolve_ch_project(
        &self,
        ch_project_id: &str,
        principal: &Principal,
        role: Role,
        scope: Scope,
    ) -> Result<Project> {
        let row = sqlx::query(
            "SELECT id, org_id, slug, name, ch_project_id, version, managed_by, created_at
             FROM projects WHERE ch_project_id = $1",
        )
        .bind(ch_project_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("project"))?;
        authorize_project(project_row(row), principal, role, scope)
    }
}

fn authorize_project(
    project: Project,
    principal: &Principal,
    role: Role,
    scope: Scope,
) -> Result<Project> {
    if (principal.org != project.org_id && principal.actor != Actor::Platform)
        || require_project(principal, project.id).is_err()
    {
        return Err(Error::NotFound("project"));
    }
    require(principal, role, scope, project.org_id)?;
    Ok(project)
}
