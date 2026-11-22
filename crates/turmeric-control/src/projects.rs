//! Projects: the settings document, origins and their first signing key.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use serde::Deserialize as _;
use serde_json::{Value, json};
use sqlx::{Postgres, Transaction, postgres::PgRow};
use turmeric_protocol::usage::Quota;
use uuid::Uuid;

use crate::*;

/// The exact remote-configuration keys `spec/edge.md` defines.
pub const REMOTE_CONFIG_KEYS: [&str; 14] = [
    "autocapture",
    "canvas",
    "console",
    "errors",
    "flush_interval_ms",
    "frustration",
    "mask_all_text",
    "navigation",
    "network",
    "network_bodies",
    "profiling",
    "replay",
    "sample_rate",
    "vitals",
];

/// The remote configuration the configuration file defaults to: a new project
/// must serialize to the same fourteen keys.
pub fn default_remote_config() -> Value {
    json!({
        "autocapture": true,
        "canvas": false,
        "console": true,
        "errors": true,
        "flush_interval_ms": 3000,
        "frustration": true,
        "mask_all_text": false,
        "navigation": true,
        "network": true,
        "network_bodies": true,
        "profiling": false,
        "replay": true,
        "sample_rate": 1.0,
        "vitals": true,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct Project {
    pub id: Uuid,
    pub org_id: Uuid,
    pub slug: String,
    pub name: String,
    /// The exact string stored in ClickHouse `project_id`.
    pub ch_project_id: String,
    /// The strong ETag source. Bumped by every change to what a read returns,
    /// including origins, settings and the signing key the read embeds.
    pub version: i64,
    pub managed_by: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewProject {
    pub org_id: Uuid,
    pub slug: String,
    pub name: String,
    pub ch_project_id: String,
    pub origins: Vec<String>,
    pub settings: ProjectSettings,
}

#[derive(Debug, Clone)]
pub struct CreatedProject {
    pub project: Project,
    pub origins: Vec<String>,
    pub settings: ProjectSettings,
    pub signing_key: SigningKey,
}

#[derive(Debug, Clone)]
pub struct ProjectDetails {
    pub project: Project,
    pub origins: Vec<String>,
    pub settings: ProjectSettings,
    pub signing_key: SigningKey,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(default)]
pub struct ProjectSettings {
    /// IANA timezone used for query buckets; quota and usage days remain UTC.
    pub timezone: String,
    pub retention_days: u32,
    pub network_retention_days: u32,
    pub token_ttl_secs: u32,
    pub edge_config_max_age_secs: u32,
    /// `opt_in` or `full`, the values `spec/edge.md` defines.
    pub consent_mode: String,
    pub remote_config_version: u32,
    pub remote_config: Value,
    /// `None` is unlimited.
    pub max_events_per_day: Option<i64>,
    pub max_replay_bytes_per_day: Option<i64>,
    pub max_network_body_bytes_per_day: Option<i64>,
    pub max_console_records_per_day: Option<i64>,
    /// Leases, running or orphaned, this project may hold at once (`query_jobs`).
    pub max_concurrent_queries: u32,
    /// Property filters that mark a person or event as a test account. The
    /// compiler applies their negation when an insight sets
    /// `filter_test_accounts`; the document never supplies the list.
    pub test_account_filters: Vec<turmeric_query::PropertyFilter>,
    /// Whether the decoded document named `test_account_filters`. A patch
    /// that omits the key keeps the stored rules; one that names the key,
    /// including an explicit empty list, replaces them. Not part of the
    /// settings document, so it is never serialized back to a client.
    #[serde(skip)]
    pub replace_test_account_filters: bool,
}

fn project_settings_body<'de, D>(
    deserializer: D,
) -> Result<
    (
        ProjectSettingsFields,
        Option<Vec<turmeric_query::PropertyFilter>>,
    ),
    D::Error,
>
where
    D: serde::Deserializer<'de>,
{
    let mut document = serde_json::Map::<String, serde_json::Value>::deserialize(deserializer)?;
    let filters = match document.remove("test_account_filters") {
        None => None,
        Some(serde_json::Value::Null) => {
            return Err(serde::de::Error::custom(
                "test_account_filters must be a list",
            ));
        }
        Some(value) => Some(serde_json::from_value(value).map_err(serde::de::Error::custom)?),
    };
    let fields = serde_json::from_value(serde_json::Value::Object(document))
        .map_err(serde::de::Error::custom)?;
    Ok((fields, filters))
}
#[derive(serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
struct ProjectSettingsFields {
    timezone: String,
    retention_days: u32,
    network_retention_days: u32,
    token_ttl_secs: u32,
    edge_config_max_age_secs: u32,
    consent_mode: String,
    remote_config_version: u32,
    remote_config: Value,
    max_events_per_day: Option<i64>,
    max_replay_bytes_per_day: Option<i64>,
    max_network_body_bytes_per_day: Option<i64>,
    max_console_records_per_day: Option<i64>,
    max_concurrent_queries: u32,
}

impl Default for ProjectSettingsFields {
    fn default() -> Self {
        let settings = ProjectSettings::default();
        Self {
            timezone: settings.timezone,
            retention_days: settings.retention_days,
            network_retention_days: settings.network_retention_days,
            token_ttl_secs: settings.token_ttl_secs,
            edge_config_max_age_secs: settings.edge_config_max_age_secs,
            consent_mode: settings.consent_mode,
            remote_config_version: settings.remote_config_version,
            remote_config: settings.remote_config,
            max_events_per_day: settings.max_events_per_day,
            max_replay_bytes_per_day: settings.max_replay_bytes_per_day,
            max_network_body_bytes_per_day: settings.max_network_body_bytes_per_day,
            max_console_records_per_day: settings.max_console_records_per_day,
            max_concurrent_queries: settings.max_concurrent_queries,
        }
    }
}

impl<'de> serde::Deserialize<'de> for ProjectSettings {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (fields, filters) = project_settings_body(deserializer)?;
        Ok(Self {
            timezone: fields.timezone,
            retention_days: fields.retention_days,
            network_retention_days: fields.network_retention_days,
            token_ttl_secs: fields.token_ttl_secs,
            edge_config_max_age_secs: fields.edge_config_max_age_secs,
            consent_mode: fields.consent_mode,
            remote_config_version: fields.remote_config_version,
            remote_config: fields.remote_config,
            max_events_per_day: fields.max_events_per_day,
            max_replay_bytes_per_day: fields.max_replay_bytes_per_day,
            max_network_body_bytes_per_day: fields.max_network_body_bytes_per_day,
            max_console_records_per_day: fields.max_console_records_per_day,
            max_concurrent_queries: fields.max_concurrent_queries,
            test_account_filters: filters.clone().unwrap_or_default(),
            replace_test_account_filters: filters.is_some(),
        })
    }
}

impl Default for ProjectSettings {
    fn default() -> Self {
        Self {
            timezone: "UTC".to_owned(),
            retention_days: 30,
            network_retention_days: 30,
            token_ttl_secs: 3600,
            edge_config_max_age_secs: 60,
            consent_mode: "opt_in".to_owned(),
            remote_config_version: 1,
            remote_config: default_remote_config(),
            max_events_per_day: None,
            max_replay_bytes_per_day: None,
            max_network_body_bytes_per_day: None,
            max_console_records_per_day: None,
            max_concurrent_queries: DEFAULT_PROJECT_QUERY_CONCURRENCY,
            test_account_filters: Vec::new(),
            replace_test_account_filters: false,
        }
    }
}

impl ProjectSettings {
    pub fn validate(&self) -> Result<()> {
        self.timezone
            .parse::<chrono_tz::Tz>()
            .map_err(|_| invalid("project settings timezone must be a known IANA timezone"))?;
        if self.retention_days < 1 {
            return Err(invalid(
                "project settings retention_days must be at least 1",
            ));
        }
        if self.network_retention_days < 1 {
            return Err(invalid(
                "project settings network_retention_days must be at least 1",
            ));
        }
        if !(10..=86_400).contains(&self.token_ttl_secs) {
            return Err(invalid(
                "project settings token_ttl_secs must be between 10 and 86400",
            ));
        }
        if !(1..=3_600).contains(&self.edge_config_max_age_secs) {
            return Err(invalid(
                "project settings edge_config_max_age_secs must be between 1 and 3600",
            ));
        }
        if !matches!(self.consent_mode.as_str(), "opt_in" | "full") {
            return Err(invalid(
                "project settings consent_mode must be opt_in or full",
            ));
        }
        validate_remote_config(&self.remote_config)?;
        if !(1..=MAX_PROJECT_QUERY_CONCURRENCY).contains(&self.max_concurrent_queries) {
            return Err(invalid(format!(
                "project settings max_concurrent_queries must be between 1 and {MAX_PROJECT_QUERY_CONCURRENCY}"
            )));
        }
        for (name, value) in [
            ("max_events_per_day", self.max_events_per_day),
            ("max_replay_bytes_per_day", self.max_replay_bytes_per_day),
            (
                "max_network_body_bytes_per_day",
                self.max_network_body_bytes_per_day,
            ),
            (
                "max_console_records_per_day",
                self.max_console_records_per_day,
            ),
        ] {
            if value.is_some_and(|value| value < 0) {
                return Err(invalid(format!(
                    "project settings {name} must be at least 0 or NULL"
                )));
            }
        }
        for (name, value) in [
            ("retention_days", self.retention_days),
            ("network_retention_days", self.network_retention_days),
            ("token_ttl_secs", self.token_ttl_secs),
            ("edge_config_max_age_secs", self.edge_config_max_age_secs),
            ("remote_config_version", self.remote_config_version),
        ] {
            i32::try_from(value)
                .map_err(|_| invalid(format!("project settings {name} is too large")))?;
        }
        turmeric_query::validate_test_account_filters(&self.test_account_filters)
            .map_err(|error| invalid(format!("project settings test_account_filters {error}")))?;
        Ok(())
    }
}

/// Maps the four daily limits onto the shared quota document. Settings
/// validation rejects negative limits; a negative value here means zero,
/// never unlimited.
impl From<&ProjectSettings> for Quota {
    fn from(settings: &ProjectSettings) -> Self {
        let limit = |value: Option<i64>| value.map(|value| u64::try_from(value).unwrap_or(0));
        Self {
            events: limit(settings.max_events_per_day),
            replay_bytes_stored: limit(settings.max_replay_bytes_per_day),
            network_body_bytes: limit(settings.max_network_body_bytes_per_day),
            console_records: limit(settings.max_console_records_per_day),
        }
    }
}

/// A project's whole document, read under its row lock. Mutations compare the
/// stored and next states, so a change that alters nothing writes nothing.
#[derive(Clone, PartialEq)]
struct State {
    project: Project,
    origins: Vec<String>,
    settings: ProjectSettings,
}

/// The columns and children of a project row being inserted.
struct NewRow<'a> {
    id: Uuid,
    org_id: Uuid,
    slug: &'a str,
    name: &'a str,
    ch_project_id: &'a str,
    origins: &'a [String],
    settings: &'a ProjectSettings,
    managed_by: Option<&'a str>,
}

/// A PUT replaces the project document. The slug is the natural key within the
/// org. `ch_project_id` is required to create and cannot change afterwards.
/// Settings replace the whole document, so omitted keys take their defaults.
#[derive(Debug)]
pub struct ProjectPut {
    pub slug: Option<String>,
    pub name: String,
    pub ch_project_id: Option<String>,
    pub origins: Vec<String>,
    pub settings: ProjectSettings,
    pub managed_by: OwnerUpdate,
}

/// A PATCH changes only the fields it names. Origins and settings, when given,
/// replace their documents.
#[derive(Debug, Default)]
pub struct ProjectPatch {
    pub slug: Option<String>,
    pub name: Option<String>,
    pub origins: Option<Vec<String>>,
    pub settings: Option<ProjectSettings>,
    /// A remote config document to merge into the stored settings under the
    /// project lock. `settings` replaces the whole document; a patch that names
    /// only `remote_config` must not carry a stale copy of the rest.
    pub remote_config: Option<serde_json::Value>,
    pub managed_by: OwnerUpdate,
}

impl Control {
    /// Creates the project, its origins, settings and first (active) signing
    /// key in one transaction.
    pub async fn create_project(&self, new: NewProject, actor: &Actor) -> Result<CreatedProject> {
        validate_slug(&new.slug, "project.slug")?;
        validate_natural_key(&new.slug, "project.slug")?;
        validate_slug(&new.ch_project_id, "project.ch_project_id")?;
        if new.name.trim().is_empty() {
            return Err(invalid("project.name must not be empty"));
        }
        let settings = new.settings;
        settings.validate()?;
        let origins = validate_origins(&new.origins)?;
        let (kid, key_bytes) = generate_key();
        let project_id = Uuid::new_v4();
        let mut transaction = self.pool.begin().await?;
        insert_project(
            &mut transaction,
            NewRow {
                id: project_id,
                org_id: new.org_id,
                slug: &new.slug,
                name: &new.name,
                ch_project_id: &new.ch_project_id,
                origins: &origins,
                settings: &settings,
                managed_by: None,
            },
        )
        .await?;
        insert_test_account_filters(
            &mut transaction,
            project_id,
            &settings.test_account_filters,
        )
        .await?;
        insert_signing_key(&mut transaction, project_id, &kid, &key_bytes, true).await?;
        emit(
            &mut transaction,
            AuditEvent {
                org: new.org_id,
                project: Some(project_id),
                actor: actor.clone(),
                resource_id: project_id,
                details: AuditDetails::ProjectCreated {
                    timezone: new.settings.timezone.clone(),
                    test_account_filters: new.settings.test_account_filters.len(),
                },
            },
        )
        .await?;
        // Read inside the transaction that wrote it: the response is the state this
        // request stored, not a later writer's.
        let details = details_on(&mut transaction, project_id).await?;
        transaction.commit().await?;
        Ok(CreatedProject {
            project: details.project,
            origins: details.origins,
            settings: details.settings,
            signing_key: details.signing_key,
        })
    }

    /// Creates the project a reference names within the org, or replaces its
    /// document. A UUID reference that matches nothing creates the project with
    /// that id. Changing nothing reports `Unchanged` and writes nothing.
    pub async fn put_project(
        &self,
        org: Uuid,
        reference: &Reference,
        put: ProjectPut,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<Written<ProjectDetails>> {
        if put.name.trim().is_empty() {
            return Err(invalid("project.name must not be empty"));
        }
        if let Some(Some(owner)) = &put.managed_by {
            validate_owner(owner)?;
        }
        let origins = validate_origins(&put.origins)?;
        let mut tx = self.pool.begin().await?;
        let Some(locked) = lock_project_in_org(&mut tx, org, reference).await? else {
            check_absent(pre)?;
            check_owner(None, &put.managed_by, pre.marker.as_deref())?;
            let (id, slug) = create_key(reference, put.slug.as_deref(), "project.slug")?;
            validate_slug(&slug, "project.slug")?;
            validate_natural_key(&slug, "project.slug")?;
            let ch_project_id = put
                .ch_project_id
                .as_deref()
                .ok_or_else(|| invalid("project.ch_project_id is required to create this"))?;
            validate_slug(ch_project_id, "project.ch_project_id")?;
            let settings = ProjectSettings {
                remote_config_version: 1,
                ..put.settings
            };
            settings.validate()?;
            let (kid, key_bytes) = generate_key();
            insert_project(
                &mut tx,
                NewRow {
                    id,
                    org_id: org,
                    slug: &slug,
                    name: &put.name,
                    ch_project_id,
                    origins: &origins,
                    settings: &settings,
                    managed_by: put.managed_by.as_ref().and_then(|owner| owner.as_deref()),
                },
            )
            .await?;
            insert_test_account_filters(&mut tx, id, &settings.test_account_filters).await?;
            insert_signing_key(&mut tx, id, &kid, &key_bytes, true).await?;
            emit(
                &mut tx,
                AuditEvent {
                    org,
                    project: Some(id),
                    actor: actor.clone(),
                    resource_id: id,
                    details: AuditDetails::ProjectCreated {
                        timezone: settings.timezone.clone(),
                        test_account_filters: settings.test_account_filters.len(),
                    },
                },
            )
            .await?;
            let details = details_on(&mut tx, id).await?;
            tx.commit().await?;
            return Ok(Written::Created(details));
        };
        let matched_by_id = reference.id == Some(locked.id);
        let stored = load_state(&mut tx, locked).await?;
        check_owner(
            stored.project.managed_by.as_deref(),
            &put.managed_by,
            pre.marker.as_deref(),
        )?;
        check_etag(
            &etag_tag(stored.project.id, stored.project.version),
            stored.project.version,
            pre,
            true,
        )?;
        if put
            .ch_project_id
            .as_deref()
            .is_some_and(|ch| ch != stored.project.ch_project_id)
        {
            return Err(Error::Conflict(
                "project.ch_project_id cannot change".to_owned(),
            ));
        }
        let slug = update_natural(
            reference,
            matched_by_id,
            &stored.project.slug,
            put.slug.as_deref(),
            "project.slug",
        )?;
        if slug != stored.project.slug {
            validate_natural_key(&slug, "project.slug")?;
        }
        let next = State {
            project: Project {
                slug,
                name: put.name,
                managed_by: match put.managed_by {
                    None => stored.project.managed_by.clone(),
                    Some(owner) => owner,
                },
                ..stored.project.clone()
            },
            origins,
            settings: settle_settings(&stored.settings, put.settings)?,
        };
        let changed = write_state(&mut tx, &stored, &next, actor).await?;
        let details = details_on(&mut tx, next.project.id).await?;
        tx.commit().await?;
        Ok(if changed {
            Written::Updated(details)
        } else {
            Written::Unchanged(details)
        })
    }

    /// Partial update. Omitted fields keep their stored value. A patch that
    /// changes nothing writes nothing and returns the stored project.
    pub async fn patch_project(
        &self,
        id: Uuid,
        patch: ProjectPatch,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<ProjectDetails> {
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
        if let Some(Some(owner)) = &patch.managed_by {
            validate_owner(owner)?;
        }
        let origins = patch.origins.as_deref().map(validate_origins).transpose()?;
        let mut tx = self.pool.begin().await?;
        let locked = lock_project_by_id(&mut tx, id).await?;
        let stored = load_state(&mut tx, locked).await?;
        check_owner(
            stored.project.managed_by.as_deref(),
            &patch.managed_by,
            pre.marker.as_deref(),
        )?;
        check_etag(
            &etag_tag(stored.project.id, stored.project.version),
            stored.project.version,
            pre,
            true,
        )?;
        let next = State {
            project: Project {
                slug: patch.slug.unwrap_or_else(|| stored.project.slug.clone()),
                name: patch.name.unwrap_or_else(|| stored.project.name.clone()),
                managed_by: match patch.managed_by {
                    None => stored.project.managed_by.clone(),
                    Some(owner) => owner,
                },
                ..stored.project.clone()
            },
            origins: origins.unwrap_or_else(|| stored.origins.clone()),
            settings: match (patch.settings, patch.remote_config) {
                // Only the remote document changes: merge it into the stored
                // settings read under the lock, never into a caller's snapshot.
                (None, Some(remote)) => {
                    let mut settings = stored.settings.clone();
                    settings.remote_config = remote;
                    settle_settings(&stored.settings, settings)?
                }
                (Some(mut settings), remote) => {
                    if let Some(remote) = remote {
                        settings.remote_config = remote;
                    }
                    // A document that omitted the key keeps the rules read
                    // under this lock; one that names it, including an
                    // explicit empty list, replaces them.
                    if !settings.replace_test_account_filters {
                        settings.test_account_filters =
                            stored.settings.test_account_filters.clone();
                    }
                    settle_settings(&stored.settings, settings)?
                }
                (None, None) => stored.settings.clone(),
            },
        };
        if next.project.slug != stored.project.slug {
            validate_natural_key(&next.project.slug, "project.slug")?;
        }
        write_state(&mut tx, &stored, &next, actor).await?;
        let details = details_on(&mut tx, id).await?;
        tx.commit().await?;
        Ok(details)
    }

    /// The project a reference names within one org, read without locking.
    pub async fn project_by_reference(&self, org: Uuid, reference: &Reference) -> Result<Project> {
        let row = sqlx::query(
            "SELECT id, org_id, slug, name, ch_project_id, version, managed_by, created_at
             FROM projects
             WHERE org_id = $1 AND (id = $2 OR slug = $3)
             ORDER BY (id = $2) DESC NULLS LAST LIMIT 1",
        )
        .bind(org)
        .bind(reference.id)
        .bind(&reference.natural)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("project"))?;
        Ok(project_row(row))
    }

    pub async fn read_project(&self, project_id: Uuid) -> Result<ProjectDetails> {
        // One snapshot for the row and every child it embeds. Each change to them moves
        // `version` in the transaction that makes it (migration 008), so one snapshot pairs
        // one ETag with one body. Separate reads could pair a version with a later state.
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;
        let details = details_on(&mut tx, project_id).await?;
        tx.commit().await?;
        Ok(details)
    }

    pub async fn origins(&self, project_id: Uuid) -> Result<Vec<String>> {
        origins_on(&self.pool, project_id).await
    }

    pub async fn settings(&self, project_id: Uuid) -> Result<ProjectSettings> {
        settings_on(&self.pool, project_id).await
    }
    /// The project's stored test-account rules; a project without a row has
    /// none. They live in their own table so replacing `project_settings`
    /// cannot reset them (see `014_test_account_filters.sql`).
    pub async fn test_account_filters(
        &self,
        project_id: Uuid,
    ) -> Result<Vec<turmeric_query::PropertyFilter>> {
        let stored: Option<serde_json::Value> = sqlx::query_scalar(
            "SELECT filters FROM project_test_account_filters WHERE project_id = $1",
        )
        .bind(project_id)
        .fetch_optional(&self.pool)
        .await?;
        stored
            .map(|value| {
                serde_json::from_value(value).map_err(|error| {
                    invalid(format!(
                        "stored test_account_filters are not the spec: {error}"
                    ))
                })
            })
            .transpose()
            .map(Option::unwrap_or_default)
    }

    /// Starts the audit transaction for a project object mutation whose bytes
    /// live outside Postgres (object storage, ClickHouse). The caller commits
    /// only after the external mutation succeeded; dropping the guard rolls
    /// the audit row back.
    pub async fn begin_project_audit(
        &self,
        project_id: Uuid,
        actor: &Actor,
        details: AuditDetails,
    ) -> Result<ProjectAudit<'_>> {
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project_id).await?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project_id),
                actor: actor.clone(),
                resource_id: project_id,
                details,
            },
        )
        .await?;
        Ok(ProjectAudit { tx })
    }
}

/// Inserts the project row with its origins and settings. Creation checks the
/// org first, so a missing org is `NotFound` rather than a foreign-key error.
async fn insert_project(
    tx: &mut Transaction<'_, Postgres>,
    row: NewRow<'_>,
) -> Result<DateTime<Utc>> {
    let org: Option<Uuid> = sqlx::query_scalar("SELECT id FROM orgs WHERE id = $1")
        .bind(row.org_id)
        .fetch_optional(&mut **tx)
        .await?;
    if org.is_none() {
        return Err(Error::NotFound("org"));
    }
    let created_at: DateTime<Utc> = sqlx::query_scalar(
        "INSERT INTO projects (id, org_id, slug, name, ch_project_id, managed_by)
         VALUES ($1, $2, $3, $4, $5, $6) RETURNING created_at",
    )
    .bind(row.id)
    .bind(row.org_id)
    .bind(row.slug)
    .bind(row.name)
    .bind(row.ch_project_id)
    .bind(row.managed_by)
    .fetch_one(&mut **tx)
    .await
    .map_err(conflict)?;
    for origin in row.origins {
        sqlx::query("INSERT INTO project_origins (project_id, origin) VALUES ($1, $2)")
            .bind(row.id)
            .bind(origin)
            .execute(&mut **tx)
            .await?;
    }
    insert_settings(tx, row.id, row.settings).await?;
    Ok(created_at)
}

async fn insert_signing_key(
    tx: &mut Transaction<'_, Postgres>,
    project: Uuid,
    kid: &str,
    key_bytes: &[u8],
    active: bool,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO signing_keys (project_id, kid, key_bytes, active) VALUES ($1, $2, $3, $4)",
    )
    .bind(project)
    .bind(kid)
    .bind(key_bytes)
    .bind(active)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// The project a reference names within one org, locked. The UUID wins over a
/// slug that happens to equal some other project's id.
async fn lock_project_in_org(
    tx: &mut Transaction<'_, Postgres>,
    org: Uuid,
    reference: &Reference,
) -> Result<Option<Project>> {
    let row = sqlx::query(
        "SELECT id, org_id, slug, name, ch_project_id, version, managed_by, created_at
         FROM projects
         WHERE org_id = $1 AND (id = $2 OR slug = $3)
         ORDER BY (id = $2) DESC NULLS LAST LIMIT 1 FOR UPDATE",
    )
    .bind(org)
    .bind(reference.id)
    .bind(&reference.natural)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(project_row))
}

async fn lock_project_by_id(tx: &mut Transaction<'_, Postgres>, id: Uuid) -> Result<Project> {
    let row = sqlx::query(
        "SELECT id, org_id, slug, name, ch_project_id, version, managed_by, created_at
         FROM projects WHERE id = $1 FOR UPDATE",
    )
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Error::NotFound("project"))?;
    Ok(project_row(row))
}

/// Reads the document a locked project row owns. Origins come back in byte order, as
/// `validate_origins` returns them: a database collation would reorder them, and the no-op
/// compare in `write_state` would then see a change that never happened.
async fn load_state(tx: &mut Transaction<'_, Postgres>, project: Project) -> Result<State> {
    let origins: Vec<String> = sqlx::query_scalar(
        "SELECT origin FROM project_origins WHERE project_id = $1 ORDER BY origin COLLATE \"C\"",
    )
    .bind(project.id)
    .fetch_all(&mut **tx)
    .await?;
    let settings = settings_on(&mut **tx, project.id).await?;
    Ok(State {
        project,
        origins,
        settings,
    })
}

/// Writes what differs between `stored` and `next` and bumps the version, all
/// under the caller's row lock. Returns `false` and writes nothing when the two
/// are equal.
async fn write_state(
    tx: &mut Transaction<'_, Postgres>,
    stored: &State,
    next: &State,
    actor: &Actor,
) -> Result<bool> {
    if next == stored {
        return Ok(false);
    }
    let id = stored.project.id;
    sqlx::query(
        "UPDATE projects SET slug = $2, name = $3, managed_by = $4
         WHERE id = $1",
    )
    .bind(id)
    .bind(&next.project.slug)
    .bind(&next.project.name)
    .bind(&next.project.managed_by)
    .execute(&mut **tx)
    .await
    .map_err(conflict)?;
    if next.origins != stored.origins {
        sqlx::query("DELETE FROM project_origins WHERE project_id = $1")
            .bind(id)
            .execute(&mut **tx)
            .await?;
        for origin in &next.origins {
            sqlx::query("INSERT INTO project_origins (project_id, origin) VALUES ($1, $2)")
                .bind(id)
                .bind(origin)
                .execute(&mut **tx)
                .await?;
        }
    }
    let (timezone, test_account_filters) = if next.settings == stored.settings {
        (None, None)
    } else {
        sqlx::query("DELETE FROM project_settings WHERE project_id = $1")
            .bind(id)
            .execute(&mut **tx)
            .await?;
        insert_settings(tx, id, &next.settings).await?;
        // The rules live in their own table, so replacing the settings row
        // alone would strand them. `next` already carries the list this write
        // stores: a patch that omitted the key was filled from the stored one.
        insert_test_account_filters(tx, id, &next.settings.test_account_filters).await?;
        (
            Some(next.settings.timezone.clone()),
            Some(next.settings.test_account_filters.len()),
        )
    };
    emit(
        tx,
        AuditEvent {
            org: stored.project.org_id,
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
    Ok(true)
}

/// Sets the server-owned remote-config version, which moves only when the
/// remote configuration document changes, then validates the document. The
/// `test_account_filters` presence flag is a decoding artifact, not state: it
/// is cleared here so the no-op compare in `write_state` sees data only.
fn settle_settings(stored: &ProjectSettings, mut next: ProjectSettings) -> Result<ProjectSettings> {
    next.replace_test_account_filters = false;
    next.remote_config_version = if stored.remote_config == next.remote_config {
        stored.remote_config_version
    } else {
        stored
            .remote_config_version
            .checked_add(1)
            .ok_or_else(|| invalid("remote config version exhausted"))?
    };
    next.validate()?;
    Ok(next)
}

pub(crate) fn project_row(row: PgRow) -> Project {
    Project {
        id: row.get("id"),
        org_id: row.get("org_id"),
        slug: row.get("slug"),
        name: row.get("name"),
        ch_project_id: row.get("ch_project_id"),
        version: row.get("version"),
        managed_by: row.get("managed_by"),
        created_at: row.get("created_at"),
    }
}

pub(crate) fn validate_origins(origins: &[String]) -> Result<Vec<String>> {
    if origins.is_empty() {
        return Err(invalid("project origins must not be empty"));
    }
    let mut unique = BTreeSet::new();
    for origin in origins {
        if !valid_origin(origin) {
            return Err(invalid(format!(
                "project origin {origin:?} must be scheme://host[:port] as a browser sends it: http or https, lowercase, no trailing slash, default port omitted"
            )));
        }
        unique.insert(origin.clone());
    }
    Ok(unique.into_iter().collect())
}

/// Accepts only an http(s) origin the URL parser serializes back to the same
/// string, matching the configuration file's rule.
fn valid_origin(origin: &str) -> bool {
    url::Url::parse(origin).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https") && url.origin().ascii_serialization() == origin
    })
}

fn validate_remote_config(value: &Value) -> Result<()> {
    let Some(object) = value.as_object() else {
        return Err(invalid(
            "project settings remote_config must be a JSON object",
        ));
    };
    if object.len() != REMOTE_CONFIG_KEYS.len()
        || REMOTE_CONFIG_KEYS
            .iter()
            .any(|key| !object.contains_key(*key))
    {
        return Err(invalid(format!(
            "project settings remote_config must have exactly the keys {}",
            REMOTE_CONFIG_KEYS.join(", ")
        )));
    }
    for key in [
        "autocapture",
        "canvas",
        "console",
        "errors",
        "frustration",
        "mask_all_text",
        "navigation",
        "network",
        "network_bodies",
        "profiling",
        "replay",
        "vitals",
    ] {
        if !object[key].is_boolean() {
            return Err(invalid(format!(
                "project settings remote_config.{key} must be a boolean"
            )));
        }
    }
    let sample_rate = object["sample_rate"]
        .as_f64()
        .ok_or_else(|| invalid("project settings remote_config.sample_rate must be a number"))?;
    if !(0.0..=1.0).contains(&sample_rate) {
        return Err(invalid(
            "project settings remote_config.sample_rate must be between 0 and 1",
        ));
    }
    let flush_interval_ms = object["flush_interval_ms"].as_u64().ok_or_else(|| {
        invalid("project settings remote_config.flush_interval_ms must be a number")
    })?;
    if flush_interval_ms < 100 {
        return Err(invalid(
            "project settings remote_config.flush_interval_ms must be at least 100",
        ));
    }
    Ok(())
}

pub(crate) async fn insert_settings(
    transaction: &mut Transaction<'_, Postgres>,
    project_id: Uuid,
    settings: &ProjectSettings,
) -> Result<()> {
    sqlx::query(
        "INSERT INTO project_settings (
             project_id, retention_days, network_retention_days, token_ttl_secs,
             edge_config_max_age_secs, consent_mode, remote_config_version,
             remote_config, max_events_per_day, max_replay_bytes_per_day,
             max_network_body_bytes_per_day, max_console_records_per_day, timezone,
             max_concurrent_queries
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
    )
    .bind(project_id)
    .bind(settings.retention_days as i32)
    .bind(settings.network_retention_days as i32)
    .bind(settings.token_ttl_secs as i32)
    .bind(settings.edge_config_max_age_secs as i32)
    .bind(&settings.consent_mode)
    .bind(settings.remote_config_version as i32)
    .bind(&settings.remote_config)
    .bind(settings.max_events_per_day)
    .bind(settings.max_replay_bytes_per_day)
    .bind(settings.max_network_body_bytes_per_day)
    .bind(settings.max_console_records_per_day)
    .bind(&settings.timezone)
    .bind(settings.max_concurrent_queries as i32)
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

/// Stores the project's test-account rules, or removes the row when the list
/// is empty. Kept out of `project_settings`: a version that predates the rules
/// replaces that row wholesale and would reset them.
pub(crate) async fn insert_test_account_filters(
    transaction: &mut Transaction<'_, Postgres>,
    project_id: Uuid,
    filters: &[turmeric_query::PropertyFilter],
) -> Result<()> {
    if filters.is_empty() {
        sqlx::query("DELETE FROM project_test_account_filters WHERE project_id = $1")
            .bind(project_id)
            .execute(&mut **transaction)
            .await?;
        return Ok(());
    }
    sqlx::query(
        "INSERT INTO project_test_account_filters (project_id, filters) VALUES ($1, $2)
         ON CONFLICT (project_id) DO UPDATE SET filters = EXCLUDED.filters",
    )
    .bind(project_id)
    .bind(serde_json::to_value(filters).expect("filters serialize"))
    .execute(&mut **transaction)
    .await?;
    Ok(())
}

pub(crate) fn settings_from_row(row: &PgRow) -> Result<ProjectSettings> {
    // A missing column is a query bug, not "no rules": treating it as an
    // empty list would delete the stored rules on the next write.
    let filters: Option<serde_json::Value> = row.try_get("test_account_filters")?;
    Ok(ProjectSettings {
        timezone: row.get("timezone"),
        retention_days: u32_from(row, "retention_days")?,
        network_retention_days: u32_from(row, "network_retention_days")?,
        token_ttl_secs: u32_from(row, "token_ttl_secs")?,
        edge_config_max_age_secs: u32_from(row, "edge_config_max_age_secs")?,
        consent_mode: row.get("consent_mode"),
        remote_config_version: u32_from(row, "remote_config_version")?,
        remote_config: row.get("remote_config"),
        max_events_per_day: row.get("max_events_per_day"),
        max_replay_bytes_per_day: row.get("max_replay_bytes_per_day"),
        max_network_body_bytes_per_day: row.get("max_network_body_bytes_per_day"),
        max_console_records_per_day: row.get("max_console_records_per_day"),
        max_concurrent_queries: u32_from(row, "max_concurrent_queries")?,
        test_account_filters: filters
            .map(|value| {
                serde_json::from_value(value).map_err(|error| {
                    invalid(format!(
                        "stored test_account_filters are not the spec: {error}"
                    ))
                })
            })
            .transpose()?
            .unwrap_or_default(),
        replace_test_account_filters: false,
    })
}

/// The project document read through `tx`: the row and every child it embeds. A
/// writer calls it before committing, so the response is its own state; a reader
/// calls it inside its snapshot.
async fn details_on(
    tx: &mut Transaction<'_, Postgres>,
    project_id: Uuid,
) -> Result<ProjectDetails> {
    let row = sqlx::query(
        "SELECT id, org_id, slug, name, ch_project_id, version, managed_by, created_at
         FROM projects WHERE id = $1",
    )
    .bind(project_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Error::NotFound("project"))?;
    let project = project_row(row);
    let origins = origins_on(&mut **tx, project_id).await?;
    let settings = settings_on(&mut **tx, project_id).await?;
    let signing_key = crate::signing_keys::signing_keys_on(&mut **tx, project_id)
        .await?
        .into_iter()
        .find(|key| key.active)
        .ok_or(Error::NotFound("active signing key"))?;
    Ok(ProjectDetails {
        project,
        origins,
        settings,
        signing_key,
    })
}

async fn origins_on<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    project_id: Uuid,
) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(
        "SELECT origin FROM project_origins WHERE project_id = $1 ORDER BY origin COLLATE \"C\"",
    )
    .bind(project_id)
    .fetch_all(executor)
    .await?)
}

/// Settings columns plus the rules joined from their own table. Every read
/// that may be written back uses this: `project_settings` has no rules
/// column, so a bare `SELECT *` decodes as an empty list.
const SETTINGS_WITH_RULES: &str = "SELECT settings.retention_days, settings.network_retention_days,
        settings.token_ttl_secs, settings.edge_config_max_age_secs,
        settings.consent_mode, settings.remote_config_version,
        settings.remote_config, settings.max_events_per_day,
        settings.max_replay_bytes_per_day,
        settings.max_network_body_bytes_per_day, settings.max_console_records_per_day,
        settings.timezone, settings.max_concurrent_queries,
        rules.filters AS test_account_filters
 FROM project_settings settings
 LEFT JOIN project_test_account_filters rules
   ON rules.project_id = settings.project_id
 WHERE settings.project_id = $1";

async fn settings_on<'e>(
    executor: impl sqlx::PgExecutor<'e>,
    project_id: Uuid,
) -> Result<ProjectSettings> {
    let row = sqlx::query(SETTINGS_WITH_RULES)
    .bind(project_id)
    .fetch_optional(executor)
    .await?;
    let Some(row) = row else {
        return Err(Error::NotFound("project settings"));
    };
    settings_from_row(&row)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_from_settings_maps_every_daily_limit() {
        let settings = ProjectSettings {
            max_events_per_day: Some(1),
            max_replay_bytes_per_day: Some(2),
            max_network_body_bytes_per_day: Some(3),
            max_console_records_per_day: Some(4),
            ..ProjectSettings::default()
        };
        assert_eq!(
            Quota::from(&settings),
            Quota {
                events: Some(1),
                replay_bytes_stored: Some(2),
                network_body_bytes: Some(3),
                console_records: Some(4),
            }
        );
        let invalid = ProjectSettings {
            max_events_per_day: Some(-1),
            ..ProjectSettings::default()
        };
        assert_eq!(
            Quota::from(&invalid).events,
            Some(0),
            "a negative limit is zero, never unlimited"
        );
    }
}
