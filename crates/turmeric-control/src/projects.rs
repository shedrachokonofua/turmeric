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

#[derive(Debug, Clone)]
pub struct Project {
    pub id: Uuid,
    pub org_id: Uuid,
    pub slug: String,
    pub name: String,
    /// The exact string stored in ClickHouse `project_id`.
    pub ch_project_id: String,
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

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectSettingsBody {
    #[serde(default, flatten)]
    fields: ProjectSettingsFields,
    /// Present exactly when the document named `test_account_filters`, so an
    /// omitted key is not the same as an explicit empty list. `null` is not a
    /// list, and the spec requires one.
    #[serde(default, deserialize_with = "optional_filter_list")]
    test_account_filters: Option<Vec<turmeric_query::PropertyFilter>>,
}

fn optional_filter_list<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<turmeric_query::PropertyFilter>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    match value {
        None => Ok(None),
        Some(serde_json::Value::Null) => Err(serde::de::Error::custom(
            "test_account_filters must be a list",
        )),
        Some(value) => serde_json::from_value(value)
            .map(Some)
            .map_err(serde::de::Error::custom),
    }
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
        let value = Value::deserialize(deserializer)?;
        let body: ProjectSettingsBody =
            serde_json::from_value(value).map_err(serde::de::Error::custom)?;
        let fields = body.fields;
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
            test_account_filters: body.test_account_filters.clone().unwrap_or_default(),
            replace_test_account_filters: body.test_account_filters.is_some(),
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
        if self.test_account_filters.len() > turmeric_query::MAX_TEST_ACCOUNT_FILTERS {
            return Err(invalid(format!(
                "project settings test_account_filters must hold at most {} rules",
                turmeric_query::MAX_TEST_ACCOUNT_FILTERS
            )));
        }
        for (index, filter) in self.test_account_filters.iter().enumerate() {
            if let Err(error) = turmeric_query::validate_test_account_filter(filter) {
                return Err(invalid(format!(
                    "project settings test_account_filters[{index}] {error}"
                )));
            }
        }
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

impl Control {
    /// Creates the project, its origins, settings and first (active) signing
    /// key in one transaction.
    pub async fn create_project(&self, new: NewProject, actor: &Actor) -> Result<CreatedProject> {
        validate_slug(&new.slug, "project.slug")?;
        validate_slug(&new.ch_project_id, "project.ch_project_id")?;
        if new.name.trim().is_empty() {
            return Err(invalid("project.name must not be empty"));
        }
        new.settings.validate()?;
        let origins = validate_origins(&new.origins)?;
        let (kid, key_bytes) = generate_key();

        let project_id = Uuid::new_v4();
        let mut transaction = self.pool.begin().await?;
        let org: Option<Uuid> = sqlx::query_scalar("SELECT id FROM orgs WHERE id = $1")
            .bind(new.org_id)
            .fetch_optional(&mut *transaction)
            .await?;
        if org.is_none() {
            return Err(Error::NotFound("org"));
        }
        let row = sqlx::query(
            "INSERT INTO projects (id, org_id, slug, name, ch_project_id)
             VALUES ($1, $2, $3, $4, $5) RETURNING created_at",
        )
        .bind(project_id)
        .bind(new.org_id)
        .bind(&new.slug)
        .bind(&new.name)
        .bind(&new.ch_project_id)
        .fetch_one(&mut *transaction)
        .await
        .map_err(conflict)?;
        for origin in &origins {
            sqlx::query("INSERT INTO project_origins (project_id, origin) VALUES ($1, $2)")
                .bind(project_id)
                .bind(origin)
                .execute(&mut *transaction)
                .await?;
        }
        insert_settings(&mut transaction, project_id, &new.settings).await?;
        insert_test_account_filters(
            &mut transaction,
            project_id,
            &new.settings.test_account_filters,
        )
        .await?;
        sqlx::query(
            "INSERT INTO signing_keys (project_id, kid, key_bytes, active)
             VALUES ($1, $2, $3, true)",
        )
        .bind(project_id)
        .bind(&kid)
        .bind(&key_bytes)
        .execute(&mut *transaction)
        .await?;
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
        transaction.commit().await?;

        let project = Project {
            id: project_id,
            org_id: new.org_id,
            slug: new.slug,
            name: new.name,
            ch_project_id: new.ch_project_id,
            created_at: row.get("created_at"),
        };
        Ok(CreatedProject {
            project,
            origins,
            settings: new.settings,
            signing_key: SigningKey {
                project_id,
                kid,
                key_bytes,
                active: true,
                created_at: Utc::now(),
            },
        })
    }

    pub async fn read_project(&self, project_id: Uuid) -> Result<ProjectDetails> {
        let row = sqlx::query(
            "SELECT id, org_id, slug, name, ch_project_id, created_at
             FROM projects WHERE id = $1",
        )
        .bind(project_id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Err(Error::NotFound("project"));
        };
        let project = Project {
            id: row.get("id"),
            org_id: row.get("org_id"),
            slug: row.get("slug"),
            name: row.get("name"),
            ch_project_id: row.get("ch_project_id"),
            created_at: row.get("created_at"),
        };
        let origins = self.origins(project_id).await?;
        let settings = self.settings(project_id).await?;
        let signing_key = self
            .signing_keys(project_id)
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

    pub async fn origins(&self, project_id: Uuid) -> Result<Vec<String>> {
        Ok(sqlx::query_scalar(
            "SELECT origin FROM project_origins WHERE project_id = $1 ORDER BY origin",
        )
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?)
    }

    pub async fn settings(&self, project_id: Uuid) -> Result<ProjectSettings> {
        let row = sqlx::query(
            "SELECT settings.retention_days, settings.network_retention_days,
                    settings.token_ttl_secs, settings.edge_config_max_age_secs,
                    settings.consent_mode, settings.remote_config_version,
                    settings.remote_config, settings.max_events_per_day,
                    settings.max_replay_bytes_per_day,
                    settings.max_network_body_bytes_per_day,
                    settings.max_console_records_per_day, settings.timezone,
                    settings.max_concurrent_queries, rules.filters AS test_account_filters
             FROM project_settings settings
             LEFT JOIN project_test_account_filters rules
               ON rules.project_id = settings.project_id
             WHERE settings.project_id = $1",
        )
        .bind(project_id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Err(Error::NotFound("project settings"));
        };
        settings_from_row(&row)
    }
    /// The project's stored test-account rules; a project without a row has
    /// none. They live in their own table so replacing `project_settings`
    /// cannot reset them (see `010_test_account_filters_table.sql`).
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
