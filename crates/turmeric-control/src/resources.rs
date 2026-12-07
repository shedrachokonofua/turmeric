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
        if principal.catalog_only {
            return Err(Error::Unauthorized);
        }
        if let Some(grants) = &principal.org_grants {
            let org_ids: Vec<Uuid> = grants
                .iter()
                .filter(|g| require(principal, Role::Viewer, Scope::ProjectsRead, g.org_id).is_ok())
                .map(|g| g.org_id)
                .collect();
            if org_ids.is_empty() {
                return Err(Error::Unauthorized);
            }
            let rows = sqlx::query(
                "SELECT id, slug, name, version, managed_by, created_at FROM orgs
                 WHERE id = ANY($1) ORDER BY id",
            )
            .bind(&org_ids)
            .fetch_all(&self.pool)
            .await?;
            return Ok(rows.into_iter().map(org_row).collect());
        }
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

    /// Lists all projects across every org the principal can read, paired with
    /// their org metadata. Optionally filters to a single org by UUID or slug.
    pub async fn list_accessible_projects(
        &self,
        principal: &Principal,
        org_filter: Option<&str>,
    ) -> Result<Vec<(Project, Org)>> {
        let mut orgs = self.list_orgs(principal).await?;
        if let Some(filter) = org_filter.map(str::trim).filter(|s| !s.is_empty()) {
            let filter_uuid = Uuid::parse_str(filter).ok();
            orgs.retain(|o| o.slug == filter || filter_uuid == Some(o.id));
        }
        if orgs.is_empty() {
            return Ok(Vec::new());
        }
        let org_ids: Vec<Uuid> = orgs.iter().map(|o| o.id).collect();
        let org_by_id: std::collections::HashMap<Uuid, Org> =
            orgs.into_iter().map(|o| (o.id, o)).collect();
        let rows = sqlx::query(
            "SELECT id, org_id, slug, name, ch_project_id, version, managed_by, created_at
             FROM projects WHERE org_id = ANY($1) AND ($2::uuid IS NULL OR id = $2)
             ORDER BY org_id, id",
        )
        .bind(&org_ids)
        .bind(principal.project)
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let project = project_row(row);
            if let Some(org) = org_by_id.get(&project.org_id) {
                out.push((project, org.clone()));
            }
        }
        Ok(out)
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
    if !principal.has_org(project.org_id) || require_project(principal, project.id).is_err() {
        return Err(Error::NotFound("project"));
    }
    require(principal, role, scope, project.org_id)?;
    Ok(project)
}
