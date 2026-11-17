//! Resource operations used by the control REST surface.

use serde_json::Value;
use uuid::Uuid;

use crate::projects::{
    insert_settings, insert_test_account_filters, settings_from_row, validate_origins,
};

use crate::*;

#[derive(Debug, Default)]
pub struct OrgPatch {
    pub slug: Option<String>,
    pub name: Option<String>,
}

/// Settings replace the settings document; its version is always server-owned.
/// Origins replace the allowlist. Omitted fields remain unchanged.
/// `remote_config` is applied inside the project lock onto the stored
/// document, so a remote-config-only patch never rewrites test-account rules
/// from a snapshot read before the lock.
#[derive(Debug, Default)]
pub struct ProjectPatch {
    pub slug: Option<String>,
    pub name: Option<String>,
    pub origins: Option<Vec<String>>,
    pub settings: Option<ProjectSettings>,
    pub remote_config: Option<Value>,
}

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
            "SELECT id, slug, name, created_at FROM orgs WHERE $1 OR id = $2 ORDER BY id",
        )
        .bind(principal.actor == Actor::Platform)
        .bind(principal.org)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(org_row).collect())
    }

    pub async fn read_org(&self, id: Uuid) -> Result<Org> {
        let row = sqlx::query("SELECT id, slug, name, created_at FROM orgs WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.pool)
            .await?
            .ok_or(Error::NotFound("org"))?;
        Ok(org_row(row))
    }

    pub async fn patch_org(&self, id: Uuid, patch: OrgPatch, actor: &Actor) -> Result<Org> {
        if let Some(slug) = &patch.slug {
            validate_slug(slug, "org.slug")?;
        }
        if patch
            .name
            .as_ref()
            .is_some_and(|name| name.trim().is_empty())
        {
            return Err(invalid("org.name must not be empty"));
        }
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query("UPDATE orgs SET slug = COALESCE($2, slug), name = COALESCE($3, name) WHERE id = $1 RETURNING id, slug, name, created_at")
            .bind(id).bind(patch.slug).bind(patch.name).fetch_optional(&mut *tx).await.map_err(conflict)?
            .ok_or(Error::NotFound("org"))?;
        emit(
            &mut tx,
            AuditEvent {
                org: id,
                project: None,
                actor: actor.clone(),
                resource_id: id,
                details: AuditDetails::OrgUpdated,
            },
        )
        .await?;
        tx.commit().await?;
        Ok(org_row(row))
    }

    /// Every project in every org, ordered by id. Operator provisioning
    /// (`turmeric bootstrap clickhouse-sync`) iterates this; there is no
    /// principal because the caller is the platform operator, not a request.
    pub async fn all_projects(&self) -> Result<Vec<Project>> {
        let rows = sqlx::query(
            "SELECT id, org_id, slug, name, ch_project_id, created_at FROM projects ORDER BY id",
        )
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(project_row).collect())
    }

    pub async fn list_projects(&self, org: Uuid, principal: &Principal) -> Result<Vec<Project>> {
        require(principal, Role::Viewer, Scope::ProjectsRead, org)?;
        let rows = sqlx::query("SELECT id, org_id, slug, name, ch_project_id, created_at FROM projects WHERE org_id = $1 AND ($2::uuid IS NULL OR id = $2) ORDER BY id")
            .bind(org).bind(principal.project).fetch_all(&self.pool).await?;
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
            "SELECT id, org_id, slug, name, ch_project_id, created_at FROM projects WHERE id = $1",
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
        let row = sqlx::query("SELECT id, org_id, slug, name, ch_project_id, created_at FROM projects WHERE ch_project_id = $1")
            .bind(ch_project_id).fetch_optional(&self.pool).await?.ok_or(Error::NotFound("project"))?;
        authorize_project(project_row(row), principal, role, scope)
    }

    pub async fn patch_project(&self, id: Uuid, patch: ProjectPatch, actor: &Actor) -> Result<()> {
        if let Some(slug) = &patch.slug {
            validate_slug(slug, "project.slug")?;
        }
        if patch
            .name
            .as_ref()
            .is_some_and(|name| name.trim().is_empty())
        {
            return Err(invalid("project.name must not be empty"));
        }
        let origins = patch.origins.as_deref().map(validate_origins).transpose()?;
        let timezone = patch
            .settings
            .as_ref()
            .map(|settings| settings.timezone.clone());
        let mut test_account_filters = None;
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, id).await?;
        sqlx::query("UPDATE projects SET slug = COALESCE($2, slug), name = COALESCE($3, name) WHERE id = $1")
            .bind(id).bind(patch.slug).bind(patch.name).execute(&mut *tx).await.map_err(conflict)?;
        if let Some(origins) = origins {
            sqlx::query("DELETE FROM project_origins WHERE project_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            for origin in origins {
                sqlx::query("INSERT INTO project_origins (project_id, origin) VALUES ($1, $2)")
                    .bind(id)
                    .bind(origin)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        let settings = match (patch.settings, patch.remote_config) {
            (None, None) => None,
            (Some(settings), remote) => Some((settings, remote)),
            (None, Some(remote)) => {
                // Read under the project lock taken by `project_org`, so a
                // concurrent settings patch cannot commit between this read
                // and the write below.
                let row = sqlx::query(
                    "SELECT settings.retention_days, settings.network_retention_days,
                            settings.token_ttl_secs, settings.edge_config_max_age_secs,
                            settings.consent_mode, settings.remote_config_version,
                            settings.remote_config, settings.max_events_per_day,
                            settings.max_replay_bytes_per_day,
                            settings.max_network_body_bytes_per_day,
                            settings.max_console_records_per_day, settings.timezone,
                            settings.max_concurrent_queries,
                            rules.filters AS test_account_filters
                     FROM project_settings settings
                     LEFT JOIN project_test_account_filters rules
                       ON rules.project_id = settings.project_id
                     WHERE settings.project_id = $1",
                )
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
                Some((settings_from_row(&row)?, Some(remote)))
            }
        };
        if let Some((mut settings, remote)) = settings {
            let row = sqlx::query("SELECT * FROM project_settings WHERE project_id = $1")
                .bind(id)
                .fetch_one(&mut *tx)
                .await?;
            let old = settings_from_row(&row)?;
            if let Some(remote) = remote {
                settings.remote_config = remote;
            }
            // A document that omitted the key keeps the rules current under
            // this lock. An explicit list, including `[]`, replaces them.
            let replace_rules = settings.replace_test_account_filters;
            if !replace_rules {
                settings.test_account_filters = old.test_account_filters.clone();
            }
            settings.remote_config_version = if old.remote_config != settings.remote_config {
                old.remote_config_version
                    .checked_add(1)
                    .ok_or_else(|| invalid("remote config version exhausted"))?
            } else {
                old.remote_config_version
            };
            settings.validate()?;
            sqlx::query("DELETE FROM project_settings WHERE project_id = $1")
                .bind(id)
                .execute(&mut *tx)
                .await?;
            insert_settings(&mut tx, id, &settings).await?;
            if replace_rules {
                insert_test_account_filters(&mut tx, id, &settings.test_account_filters).await?;
                test_account_filters = Some(settings.test_account_filters.len());
            }
        }
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(id),
                actor: actor.clone(),
                resource_id: id,
                details: AuditDetails::ProjectUpdated {
                    timezone,
                    test_account_filters,
                },
            },
        )
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn list_members(&self, org: Uuid) -> Result<Vec<Member>> {
        let rows = sqlx::query(
            "SELECT id, org_id, user_id, email, role FROM members WHERE org_id = $1 ORDER BY id",
        )
        .bind(org)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(member_row).collect()
    }

    pub async fn member_by_user_id(&self, org: Uuid, user: &str) -> Result<Member> {
        let row = sqlx::query("SELECT id, org_id, user_id, email, role FROM members WHERE org_id = $1 AND user_id = $2")
            .bind(org).bind(user).fetch_optional(&self.pool).await?.ok_or(Error::NotFound("member"))?;
        member_row(row)
    }

    pub async fn list_service_accounts(&self, org: Uuid) -> Result<Vec<ServiceAccount>> {
        let rows = sqlx::query(
            "SELECT id, org_id, name, disabled FROM service_accounts WHERE org_id = $1 ORDER BY id",
        )
        .bind(org)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| ServiceAccount {
                id: row.get("id"),
                org: row.get("org_id"),
                name: row.get("name"),
                disabled: row.get("disabled"),
            })
            .collect())
    }

    /// HTTP issuance must use this attenuating entry point, not bootstrap's
    /// actor-only creation method. A child cannot broaden its issuer.
    pub async fn issue_api_token(
        &self,
        new: NewApiToken,
        issuer: &Principal,
    ) -> Result<CreatedApiToken> {
        require(issuer, Role::Admin, Scope::TokensWrite, new.org)?;
        if new.min_role > issuer.role
            || new
                .scopes
                .iter()
                .any(|scope| !issuer.scopes.contains(scope))
            || (issuer.actor != Actor::Platform && new.actor == Actor::Platform)
            || issuer.project.is_some_and(|pin| new.project != Some(pin))
        {
            return Err(Error::Unauthorized);
        }
        self.create_api_token(new, &issuer.actor).await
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

fn org_row(row: sqlx::postgres::PgRow) -> Org {
    Org {
        id: row.get("id"),
        slug: row.get("slug"),
        name: row.get("name"),
        created_at: row.get("created_at"),
    }
}

fn project_row(row: sqlx::postgres::PgRow) -> Project {
    Project {
        id: row.get("id"),
        org_id: row.get("org_id"),
        slug: row.get("slug"),
        name: row.get("name"),
        ch_project_id: row.get("ch_project_id"),
        created_at: row.get("created_at"),
    }
}

fn member_row(row: sqlx::postgres::PgRow) -> Result<Member> {
    Ok(Member {
        id: row.get("id"),
        org: row.get("org_id"),
        user_id: row.get("user_id"),
        email: row.get("email"),
        role: row.get::<String, _>("role").parse()?,
    })
}
