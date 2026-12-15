//! Control-plane CRUD for Phase 3 & Phase 4 workspace entities:
//! saved insights, dashboards, annotations, cohorts, alerts, AI scanners/scouts,
//! scanner results + calibration ratings, and browser OIDC sessions.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::Row as _;
use uuid::Uuid;

use crate::{Actor, Control, Error, Principal, Result, Role, Scope};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SavedInsight {
    pub id: Uuid,
    pub project_id: Uuid,
    pub name: String,
    pub description: String,
    pub kind: String,
    pub query: Value,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Dashboard {
    pub id: Uuid,
    pub project_id: Uuid,
    pub name: String,
    pub description: String,
    pub layout: Value,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Annotation {
    pub id: Uuid,
    pub project_id: Uuid,
    pub dashboard_id: Option<Uuid>,
    pub ts: DateTime<Utc>,
    pub title: String,
    pub body: String,
    pub kind: String,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Cohort {
    pub id: Uuid,
    pub project_id: Uuid,
    pub name: String,
    pub description: String,
    pub definition: Value,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertRule {
    pub id: Uuid,
    pub project_id: Uuid,
    pub name: String,
    pub kind: String,
    pub config: Value,
    pub webhook_url: String,
    pub enabled: bool,
    pub last_fired_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertEvent {
    pub id: Uuid,
    pub alert_id: Uuid,
    pub project_id: Uuid,
    pub fired_at: DateTime<Utc>,
    pub severity: String,
    pub summary: String,
    pub payload: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AiScanner {
    pub id: Uuid,
    pub project_id: Uuid,
    pub name: String,
    pub kind: String,
    pub prompt: String,
    pub executor: String,
    pub model: String,
    pub enabled: bool,
    pub sample_rate: f64,
    pub max_budget_cents: i32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AiScannerResult {
    pub id: Uuid,
    pub scanner_id: Uuid,
    pub project_id: Uuid,
    pub session_id: String,
    pub score: f64,
    pub severity: String,
    pub title: String,
    pub summary: String,
    pub evidence: Value,
    pub pii_redacted: bool,
    pub cost_cents: i32,
    pub calibration_rating: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OidcSessionInfo {
    pub org_id: Uuid,
    pub member_id: Option<Uuid>,
    pub subject: String,
    pub email: String,
    pub role: String,
    pub expires_at: DateTime<Utc>,
}

fn validate_nonempty(field: &str, value: &str, max_len: usize) -> Result<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.len() > max_len {
        return Err(Error::Invalid(format!(
            "{field} must be 1..={max_len} characters"
        )));
    }
    Ok(trimmed.to_owned())
}

pub struct NewAnnotation<'a> {
    pub project_id: Uuid,
    pub dashboard_id: Option<Uuid>,
    pub ts: DateTime<Utc>,
    pub title: &'a str,
    pub body: &'a str,
    pub kind: &'a str,
    pub created_by: &'a str,
}

pub struct NewScanner<'a> {
    pub project_id: Uuid,
    pub name: &'a str,
    pub kind: &'a str,
    pub prompt: &'a str,
    pub executor: &'a str,
    pub model: &'a str,
    pub enabled: bool,
    pub sample_rate: f64,
    pub max_budget_cents: i32,
}

pub struct NewScannerResult<'a> {
    pub scanner_id: Uuid,
    pub project_id: Uuid,
    pub session_id: &'a str,
    pub score: f64,
    pub severity: &'a str,
    pub title: &'a str,
    pub summary: &'a str,
    pub evidence: Value,
    pub pii_redacted: bool,
    pub cost_cents: i32,
}

impl Control {
    // ---- Saved Insights ----

    pub async fn list_saved_insights(&self, project_id: Uuid) -> Result<Vec<SavedInsight>> {
        let rows = sqlx::query(
            "SELECT id, project_id, name, description, kind, query, created_by, created_at, updated_at
             FROM saved_insights WHERE project_id = $1 ORDER BY updated_at DESC LIMIT 200",
        )
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| SavedInsight {
                id: r.get("id"),
                project_id: r.get("project_id"),
                name: r.get("name"),
                description: r.get("description"),
                kind: r.get("kind"),
                query: r.get("query"),
                created_by: r.get("created_by"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    pub async fn create_saved_insight(
        &self,
        project_id: Uuid,
        name: &str,
        description: &str,
        kind: &str,
        query: Value,
        created_by: &str,
    ) -> Result<SavedInsight> {
        let name = validate_nonempty("name", name, 128)?;
        let kind = validate_nonempty("kind", kind, 32)?;
        let id = Uuid::new_v4();
        let row = sqlx::query(
            "INSERT INTO saved_insights (id, project_id, name, description, kind, query, created_by)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             RETURNING id, project_id, name, description, kind, query, created_by, created_at, updated_at",
        )
        .bind(id)
        .bind(project_id)
        .bind(&name)
        .bind(description.trim())
        .bind(&kind)
        .bind(&query)
        .bind(created_by)
        .fetch_one(&self.pool)
        .await?;
        Ok(SavedInsight {
            id: row.get("id"),
            project_id: row.get("project_id"),
            name: row.get("name"),
            description: row.get("description"),
            kind: row.get("kind"),
            query: row.get("query"),
            created_by: row.get("created_by"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn update_saved_insight(
        &self,
        project_id: Uuid,
        id: Uuid,
        name: &str,
        description: &str,
        kind: &str,
        query: Value,
    ) -> Result<SavedInsight> {
        let name = validate_nonempty("name", name, 128)?;
        let kind = validate_nonempty("kind", kind, 32)?;
        let row = sqlx::query(
            "UPDATE saved_insights
             SET name = $3, description = $4, kind = $5, query = $6, updated_at = now()
             WHERE project_id = $1 AND id = $2
             RETURNING id, project_id, name, description, kind, query, created_by, created_at, updated_at",
        )
        .bind(project_id)
        .bind(id)
        .bind(&name)
        .bind(description.trim())
        .bind(&kind)
        .bind(&query)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("resource"))?;
        Ok(SavedInsight {
            id: row.get("id"),
            project_id: row.get("project_id"),
            name: row.get("name"),
            description: row.get("description"),
            kind: row.get("kind"),
            query: row.get("query"),
            created_by: row.get("created_by"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn delete_saved_insight(&self, project_id: Uuid, id: Uuid) -> Result<()> {
        let res = sqlx::query("DELETE FROM saved_insights WHERE project_id = $1 AND id = $2")
            .bind(project_id)
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound("resource"));
        }
        Ok(())
    }

    // ---- Dashboards & Annotations ----

    pub async fn list_dashboards(&self, project_id: Uuid) -> Result<Vec<Dashboard>> {
        let rows = sqlx::query(
            "SELECT id, project_id, name, description, layout, created_by, created_at, updated_at
             FROM dashboards WHERE project_id = $1 ORDER BY updated_at DESC LIMIT 100",
        )
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| Dashboard {
                id: r.get("id"),
                project_id: r.get("project_id"),
                name: r.get("name"),
                description: r.get("description"),
                layout: r.get("layout"),
                created_by: r.get("created_by"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    pub async fn create_dashboard(
        &self,
        project_id: Uuid,
        name: &str,
        description: &str,
        layout: Value,
        created_by: &str,
    ) -> Result<Dashboard> {
        let name = validate_nonempty("name", name, 128)?;
        let id = Uuid::new_v4();
        let row = sqlx::query(
            "INSERT INTO dashboards (id, project_id, name, description, layout, created_by)
             VALUES ($1, $2, $3, $4, $5, $6)
             RETURNING id, project_id, name, description, layout, created_by, created_at, updated_at",
        )
        .bind(id)
        .bind(project_id)
        .bind(&name)
        .bind(description.trim())
        .bind(&layout)
        .bind(created_by)
        .fetch_one(&self.pool)
        .await?;
        Ok(Dashboard {
            id: row.get("id"),
            project_id: row.get("project_id"),
            name: row.get("name"),
            description: row.get("description"),
            layout: row.get("layout"),
            created_by: row.get("created_by"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn update_dashboard(
        &self,
        project_id: Uuid,
        id: Uuid,
        name: &str,
        description: &str,
        layout: Value,
    ) -> Result<Dashboard> {
        let name = validate_nonempty("name", name, 128)?;
        let row = sqlx::query(
            "UPDATE dashboards SET name = $3, description = $4, layout = $5, updated_at = now()
             WHERE project_id = $1 AND id = $2
             RETURNING id, project_id, name, description, layout, created_by, created_at, updated_at",
        )
        .bind(project_id)
        .bind(id)
        .bind(&name)
        .bind(description.trim())
        .bind(&layout)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("resource"))?;
        Ok(Dashboard {
            id: row.get("id"),
            project_id: row.get("project_id"),
            name: row.get("name"),
            description: row.get("description"),
            layout: row.get("layout"),
            created_by: row.get("created_by"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn delete_dashboard(&self, project_id: Uuid, id: Uuid) -> Result<()> {
        let res = sqlx::query("DELETE FROM dashboards WHERE project_id = $1 AND id = $2")
            .bind(project_id)
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound("resource"));
        }
        Ok(())
    }

    pub async fn list_annotations(&self, project_id: Uuid) -> Result<Vec<Annotation>> {
        let rows = sqlx::query(
            "SELECT id, project_id, dashboard_id, ts, title, body, kind, created_by, created_at
             FROM annotations WHERE project_id = $1 ORDER BY ts DESC LIMIT 200",
        )
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| Annotation {
                id: r.get("id"),
                project_id: r.get("project_id"),
                dashboard_id: r.get("dashboard_id"),
                ts: r.get("ts"),
                title: r.get("title"),
                body: r.get("body"),
                kind: r.get("kind"),
                created_by: r.get("created_by"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    pub async fn create_annotation(&self, input: NewAnnotation<'_>) -> Result<Annotation> {
        let title = validate_nonempty("title", input.title, 160)?;
        let kind = if matches!(input.kind, "manual" | "release" | "alert") {
            input.kind
        } else {
            "manual"
        };
        let id = Uuid::new_v4();
        let row = sqlx::query(
            "INSERT INTO annotations (id, project_id, dashboard_id, ts, title, body, kind, created_by)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             RETURNING id, project_id, dashboard_id, ts, title, body, kind, created_by, created_at",
        )
        .bind(id)
        .bind(input.project_id)
        .bind(input.dashboard_id)
        .bind(input.ts)
        .bind(&title)
        .bind(input.body.trim())
        .bind(kind)
        .bind(input.created_by)
        .fetch_one(&self.pool)
        .await?;
        Ok(Annotation {
            id: row.get("id"),
            project_id: row.get("project_id"),
            dashboard_id: row.get("dashboard_id"),
            ts: row.get("ts"),
            title: row.get("title"),
            body: row.get("body"),
            kind: row.get("kind"),
            created_by: row.get("created_by"),
            created_at: row.get("created_at"),
        })
    }

    pub async fn delete_annotation(&self, project_id: Uuid, id: Uuid) -> Result<()> {
        let res = sqlx::query("DELETE FROM annotations WHERE project_id = $1 AND id = $2")
            .bind(project_id)
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound("resource"));
        }
        Ok(())
    }

    // ---- Cohorts ----

    pub async fn list_cohorts(&self, project_id: Uuid) -> Result<Vec<Cohort>> {
        let rows = sqlx::query(
            "SELECT id, project_id, name, description, definition, created_by, created_at, updated_at
             FROM cohorts WHERE project_id = $1 ORDER BY updated_at DESC LIMIT 100",
        )
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| Cohort {
                id: r.get("id"),
                project_id: r.get("project_id"),
                name: r.get("name"),
                description: r.get("description"),
                definition: r.get("definition"),
                created_by: r.get("created_by"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    pub async fn create_cohort(
        &self,
        project_id: Uuid,
        name: &str,
        description: &str,
        definition: Value,
        created_by: &str,
    ) -> Result<Cohort> {
        let name = validate_nonempty("name", name, 128)?;
        let id = Uuid::new_v4();
        let row = sqlx::query(
            "INSERT INTO cohorts (id, project_id, name, description, definition, created_by)
             VALUES ($1, $2, $3, $4, $5, $6)
             RETURNING id, project_id, name, description, definition, created_by, created_at, updated_at",
        )
        .bind(id)
        .bind(project_id)
        .bind(&name)
        .bind(description.trim())
        .bind(&definition)
        .bind(created_by)
        .fetch_one(&self.pool)
        .await?;
        Ok(Cohort {
            id: row.get("id"),
            project_id: row.get("project_id"),
            name: row.get("name"),
            description: row.get("description"),
            definition: row.get("definition"),
            created_by: row.get("created_by"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn delete_cohort(&self, project_id: Uuid, id: Uuid) -> Result<()> {
        let res = sqlx::query("DELETE FROM cohorts WHERE project_id = $1 AND id = $2")
            .bind(project_id)
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound("resource"));
        }
        Ok(())
    }

    // ---- Alerts ----

    pub async fn list_alerts(&self, project_id: Uuid) -> Result<Vec<AlertRule>> {
        let rows = sqlx::query(
            "SELECT id, project_id, name, kind, config, webhook_url, enabled, last_fired_at, created_at, updated_at
             FROM alerts WHERE project_id = $1 ORDER BY updated_at DESC LIMIT 100",
        )
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| AlertRule {
                id: r.get("id"),
                project_id: r.get("project_id"),
                name: r.get("name"),
                kind: r.get("kind"),
                config: r.get("config"),
                webhook_url: r.get("webhook_url"),
                enabled: r.get("enabled"),
                last_fired_at: r.get("last_fired_at"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    pub async fn get_alert(&self, project_id: Uuid, id: Uuid) -> Result<AlertRule> {
        let r = sqlx::query(
            "SELECT id, project_id, name, kind, config, webhook_url, enabled, last_fired_at, created_at, updated_at
             FROM alerts WHERE project_id = $1 AND id = $2",
        )
        .bind(project_id)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("resource"))?;
        Ok(AlertRule {
            id: r.get("id"),
            project_id: r.get("project_id"),
            name: r.get("name"),
            kind: r.get("kind"),
            config: r.get("config"),
            webhook_url: r.get("webhook_url"),
            enabled: r.get("enabled"),
            last_fired_at: r.get("last_fired_at"),
            created_at: r.get("created_at"),
            updated_at: r.get("updated_at"),
        })
    }

    pub async fn create_alert(
        &self,
        project_id: Uuid,
        name: &str,
        kind: &str,
        config: Value,
        webhook_url: &str,
        enabled: bool,
    ) -> Result<AlertRule> {
        let name = validate_nonempty("name", name, 128)?;
        if !matches!(
            kind,
            "metric_threshold"
                | "error_spike"
                | "release_regression"
                | "frustration_spike"
                | "action_failure"
                | "lcp_latency"
                | "telemetry_gap"
                | "responsive"
                | "instrumentation"
        ) {
            return Err(Error::Invalid("unsupported alert kind".into()));
        }
        let id = Uuid::new_v4();
        let r = sqlx::query(
            "INSERT INTO alerts (id, project_id, name, kind, config, webhook_url, enabled)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             RETURNING id, project_id, name, kind, config, webhook_url, enabled, last_fired_at, created_at, updated_at",
        )
        .bind(id)
        .bind(project_id)
        .bind(&name)
        .bind(kind)
        .bind(&config)
        .bind(webhook_url.trim())
        .bind(enabled)
        .fetch_one(&self.pool)
        .await?;
        Ok(AlertRule {
            id: r.get("id"),
            project_id: r.get("project_id"),
            name: r.get("name"),
            kind: r.get("kind"),
            config: r.get("config"),
            webhook_url: r.get("webhook_url"),
            enabled: r.get("enabled"),
            last_fired_at: r.get("last_fired_at"),
            created_at: r.get("created_at"),
            updated_at: r.get("updated_at"),
        })
    }

    pub async fn update_alert(
        &self,
        project_id: Uuid,
        id: Uuid,
        name: &str,
        config: Value,
        webhook_url: &str,
        enabled: bool,
    ) -> Result<AlertRule> {
        let name = validate_nonempty("name", name, 128)?;
        let r = sqlx::query(
            "UPDATE alerts SET name = $3, config = $4, webhook_url = $5, enabled = $6, updated_at = now()
             WHERE project_id = $1 AND id = $2
             RETURNING id, project_id, name, kind, config, webhook_url, enabled, last_fired_at, created_at, updated_at",
        )
        .bind(project_id)
        .bind(id)
        .bind(&name)
        .bind(&config)
        .bind(webhook_url.trim())
        .bind(enabled)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("resource"))?;
        Ok(AlertRule {
            id: r.get("id"),
            project_id: r.get("project_id"),
            name: r.get("name"),
            kind: r.get("kind"),
            config: r.get("config"),
            webhook_url: r.get("webhook_url"),
            enabled: r.get("enabled"),
            last_fired_at: r.get("last_fired_at"),
            created_at: r.get("created_at"),
            updated_at: r.get("updated_at"),
        })
    }

    pub async fn delete_alert(&self, project_id: Uuid, id: Uuid) -> Result<()> {
        let res = sqlx::query("DELETE FROM alerts WHERE project_id = $1 AND id = $2")
            .bind(project_id)
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound("resource"));
        }
        Ok(())
    }

    pub async fn list_alert_events(&self, project_id: Uuid) -> Result<Vec<AlertEvent>> {
        let rows = sqlx::query(
            "SELECT id, alert_id, project_id, fired_at, severity, summary, payload
             FROM alert_events WHERE project_id = $1 ORDER BY fired_at DESC LIMIT 100",
        )
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| AlertEvent {
                id: r.get("id"),
                alert_id: r.get("alert_id"),
                project_id: r.get("project_id"),
                fired_at: r.get("fired_at"),
                severity: r.get("severity"),
                summary: r.get("summary"),
                payload: r.get("payload"),
            })
            .collect())
    }

    // ---- AI Scanners / Scouts ----

    pub async fn list_scanners(&self, project_id: Uuid) -> Result<Vec<AiScanner>> {
        let rows = sqlx::query(
            "SELECT id, project_id, name, kind, prompt, executor, model, enabled, sample_rate, max_budget_cents, created_at, updated_at
             FROM ai_scanners WHERE project_id = $1 ORDER BY updated_at DESC LIMIT 100",
        )
        .bind(project_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| AiScanner {
                id: r.get("id"),
                project_id: r.get("project_id"),
                name: r.get("name"),
                kind: r.get("kind"),
                prompt: r.get("prompt"),
                executor: r.get("executor"),
                model: r.get("model"),
                enabled: r.get("enabled"),
                sample_rate: r.get("sample_rate"),
                max_budget_cents: r.get("max_budget_cents"),
                created_at: r.get("created_at"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    pub async fn get_scanner(&self, project_id: Uuid, id: Uuid) -> Result<AiScanner> {
        let r = sqlx::query(
            "SELECT id, project_id, name, kind, prompt, executor, model, enabled, sample_rate, max_budget_cents, created_at, updated_at
             FROM ai_scanners WHERE project_id = $1 AND id = $2",
        )
        .bind(project_id)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("resource"))?;
        Ok(AiScanner {
            id: r.get("id"),
            project_id: r.get("project_id"),
            name: r.get("name"),
            kind: r.get("kind"),
            prompt: r.get("prompt"),
            executor: r.get("executor"),
            model: r.get("model"),
            enabled: r.get("enabled"),
            sample_rate: r.get("sample_rate"),
            max_budget_cents: r.get("max_budget_cents"),
            created_at: r.get("created_at"),
            updated_at: r.get("updated_at"),
        })
    }

    pub async fn create_scanner(&self, input: NewScanner<'_>) -> Result<AiScanner> {
        let name = validate_nonempty("name", input.name, 128)?;
        validate_scanner(input.kind, input.executor)?;
        let sample_rate = input.sample_rate.clamp(0.0, 1.0);
        let max_budget_cents = input.max_budget_cents.clamp(0, 100_000);
        let id = Uuid::new_v4();
        let r = sqlx::query(
            "INSERT INTO ai_scanners (id, project_id, name, kind, prompt, executor, model, enabled, sample_rate, max_budget_cents)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
             RETURNING id, project_id, name, kind, prompt, executor, model, enabled, sample_rate, max_budget_cents, created_at, updated_at",
        )
        .bind(id)
        .bind(input.project_id)
        .bind(&name)
        .bind(input.kind)
        .bind(input.prompt.trim())
        .bind(input.executor)
        .bind(input.model.trim())
        .bind(input.enabled)
        .bind(sample_rate)
        .bind(max_budget_cents)
        .fetch_one(&self.pool)
        .await?;
        Ok(AiScanner {
            id: r.get("id"),
            project_id: r.get("project_id"),
            name: r.get("name"),
            kind: r.get("kind"),
            prompt: r.get("prompt"),
            executor: r.get("executor"),
            model: r.get("model"),
            enabled: r.get("enabled"),
            sample_rate: r.get("sample_rate"),
            max_budget_cents: r.get("max_budget_cents"),
            created_at: r.get("created_at"),
            updated_at: r.get("updated_at"),
        })
    }

    pub async fn delete_scanner(&self, project_id: Uuid, id: Uuid) -> Result<()> {
        let res = sqlx::query("DELETE FROM ai_scanners WHERE project_id = $1 AND id = $2")
            .bind(project_id)
            .bind(id)
            .execute(&self.pool)
            .await?;
        if res.rows_affected() == 0 {
            return Err(Error::NotFound("resource"));
        }
        Ok(())
    }

    pub async fn insert_scanner_result(
        &self,
        input: NewScannerResult<'_>,
    ) -> Result<AiScannerResult> {
        let id = Uuid::new_v4();
        let r = sqlx::query(
            "INSERT INTO ai_scanner_results
                (id, scanner_id, project_id, session_id, score, severity, title, summary, evidence, pii_redacted, cost_cents)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
             RETURNING id, scanner_id, project_id, session_id, score, severity, title, summary, evidence, pii_redacted, cost_cents, calibration_rating, created_at",
        )
        .bind(id)
        .bind(input.scanner_id)
        .bind(input.project_id)
        .bind(input.session_id)
        .bind(input.score)
        .bind(input.severity)
        .bind(input.title)
        .bind(input.summary)
        .bind(&input.evidence)
        .bind(input.pii_redacted)
        .bind(input.cost_cents)
        .fetch_one(&self.pool)
        .await?;
        Ok(AiScannerResult {
            id: r.get("id"),
            scanner_id: r.get("scanner_id"),
            project_id: r.get("project_id"),
            session_id: r.get("session_id"),
            score: r.get("score"),
            severity: r.get("severity"),
            title: r.get("title"),
            summary: r.get("summary"),
            evidence: r.get("evidence"),
            pii_redacted: r.get("pii_redacted"),
            cost_cents: r.get("cost_cents"),
            calibration_rating: r.get("calibration_rating"),
            created_at: r.get("created_at"),
        })
    }

    pub async fn list_scanner_results(
        &self,
        project_id: Uuid,
        limit: i64,
    ) -> Result<Vec<AiScannerResult>> {
        let limit = limit.clamp(1, 200);
        let rows = sqlx::query(
            "SELECT id, scanner_id, project_id, session_id, score, severity, title, summary, evidence, pii_redacted, cost_cents, calibration_rating, created_at
             FROM ai_scanner_results WHERE project_id = $1 ORDER BY created_at DESC LIMIT $2",
        )
        .bind(project_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|r| AiScannerResult {
                id: r.get("id"),
                scanner_id: r.get("scanner_id"),
                project_id: r.get("project_id"),
                session_id: r.get("session_id"),
                score: r.get("score"),
                severity: r.get("severity"),
                title: r.get("title"),
                summary: r.get("summary"),
                evidence: r.get("evidence"),
                pii_redacted: r.get("pii_redacted"),
                cost_cents: r.get("cost_cents"),
                calibration_rating: r.get("calibration_rating"),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    pub async fn rate_scanner_result(
        &self,
        project_id: Uuid,
        result_id: Uuid,
        rating: &str,
    ) -> Result<AiScannerResult> {
        if !RATINGS.contains(&rating) {
            return Err(Error::Invalid("rating must be good or bad".into()));
        }
        let r = sqlx::query(
            "UPDATE ai_scanner_results SET calibration_rating = $3
             WHERE project_id = $1 AND id = $2
             RETURNING id, scanner_id, project_id, session_id, score, severity, title, summary, evidence, pii_redacted, cost_cents, calibration_rating, created_at",
        )
        .bind(project_id)
        .bind(result_id)
        .bind(rating)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("resource"))?;
        Ok(AiScannerResult {
            id: r.get("id"),
            scanner_id: r.get("scanner_id"),
            project_id: r.get("project_id"),
            session_id: r.get("session_id"),
            score: r.get("score"),
            severity: r.get("severity"),
            title: r.get("title"),
            summary: r.get("summary"),
            evidence: r.get("evidence"),
            pii_redacted: r.get("pii_redacted"),
            cost_cents: r.get("cost_cents"),
            calibration_rating: r.get("calibration_rating"),
            created_at: r.get("created_at"),
        })
    }

    // ---- OIDC Browser Sessions ----

    pub async fn create_oidc_session(
        &self,
        org_id: Uuid,
        member_id: Option<Uuid>,
        subject: &str,
        email: &str,
        role: Role,
        ttl_secs: i64,
    ) -> Result<String> {
        let raw_token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let hash = Sha256::digest(raw_token.as_bytes()).to_vec();
        let expires_at = Utc::now() + chrono::Duration::seconds(ttl_secs.clamp(300, 86_400 * 14));
        sqlx::query(
            "INSERT INTO oidc_sessions (token_hash, org_id, member_id, subject, email, role, expires_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(&hash)
        .bind(org_id)
        .bind(member_id)
        .bind(subject)
        .bind(email)
        .bind(role.as_str())
        .bind(expires_at)
        .execute(&self.pool)
        .await?;
        Ok(raw_token)
    }

    pub async fn authenticate_oidc_cookie(&self, raw_token: &str) -> Result<Principal> {
        if raw_token.len() < 32 {
            return Err(Error::Unauthorized);
        }
        let hash = Sha256::digest(raw_token.as_bytes()).to_vec();
        let row = sqlx::query(
            "SELECT org_id, member_id, role FROM oidc_sessions
             WHERE token_hash = $1 AND expires_at > now()",
        )
        .bind(&hash)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::Unauthorized)?;
        let org: Uuid = row.get("org_id");
        let member_id: Option<Uuid> = row.get("member_id");
        let role_str: String = row.get("role");
        let role: Role = role_str.parse().unwrap_or(Role::Viewer);
        let actor = match member_id {
            Some(id) => Actor::Member(id),
            None => Actor::Platform,
        };
        let scopes: Vec<Scope> = if role == Role::Viewer {
            Scope::ALL.into_iter().filter(|s| !s.is_write()).collect()
        } else {
            Scope::ALL.to_vec()
        };
        Ok(Principal::single_org(org, actor, role, scopes, None))
    }

    pub async fn delete_oidc_session(&self, raw_token: &str) -> Result<()> {
        let hash = Sha256::digest(raw_token.as_bytes()).to_vec();
        sqlx::query("DELETE FROM oidc_sessions WHERE token_hash = $1")
            .bind(&hash)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Resolve a member by IdP subject or email, or fall back to the first org
    /// when a single-tenant homelab deployment enables OIDC auto-provisioning.
    pub async fn resolve_oidc_subject(
        &self,
        subject: &str,
        email: &str,
    ) -> Result<Option<(Uuid, Option<Uuid>, Role)>> {
        if let Some(row) = sqlx::query(
            "SELECT id, org_id, role FROM members WHERE deleted_at IS NULL AND (user_id = $1 OR ($2 != '' AND lower(email) = lower($2))) LIMIT 1",
        )
        .bind(subject)
        .bind(email)
        .fetch_optional(&self.pool)
        .await?
        {
            let member_id: Uuid = row.get("id");
            let org_id: Uuid = row.get("org_id");
            let role_str: String = row.get("role");
            let role: Role = role_str.parse().unwrap_or(Role::Member);
            return Ok(Some((org_id, Some(member_id), role)));
        }
        // Single-org fallback when the operator has bootstrapped an org.
        if let Some(row) = sqlx::query("SELECT id FROM orgs ORDER BY created_at ASC LIMIT 1")
            .fetch_optional(&self.pool)
            .await?
        {
            let org_id: Uuid = row.get("id");
            return Ok(Some((org_id, None, Role::Owner)));
        }
        Ok(None)
    }
}

pub const SCANNER_KINDS: &[&str] = &["breakage", "frustration", "summary", "funnel_usability"];
#[test]
fn scanner_bindings_are_current() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let quoted = |items: &[&str]| items.iter().map(|v| format!("{v:?}")).collect::<Vec<_>>();
    let header = "// Generated from turmeric-control workspace enums. Do not edit.";
    let ts = format!(
        "{header}\nexport type ScannerKind = {};\nexport type ScannerRating = {};\n",
        quoted(SCANNER_KINDS).join(" | "),
        quoted(RATINGS).join(" | ")
    );
    let go = format!(
        "{header}\npackage provider\n\nvar scannerKinds = []string{{{}}}\n",
        quoted(SCANNER_KINDS).join(", ")
    );
    for (file, body) in [
        ("ui/src/lib/scanner.gen.ts", ts),
        (
            "terraform-provider-turmeric/internal/provider/scanner_gen.go",
            go,
        ),
    ] {
        let path = root.join(file);
        if std::env::var_os("UPDATE_SPEC").is_some() {
            std::fs::write(&path, &body).unwrap()
        }
        assert_eq!(std::fs::read_to_string(path).unwrap(), body)
    }
}
pub const RATINGS: &[&str] = &["good", "bad"];
fn validate_scanner(kind: &str, executor: &str) -> Result<()> {
    if !SCANNER_KINDS.contains(&kind) || executor != "deterministic" {
        return Err(Error::Invalid(
            "unsupported scanner kind or executor".into(),
        ));
    }
    Ok(())
}
impl crate::Control {
    pub async fn update_scanner(&self, id: Uuid, input: NewScanner<'_>) -> Result<AiScanner> {
        validate_scanner(input.kind, input.executor)?;
        let name = validate_nonempty("name", input.name, 128)?;
        sqlx::query("UPDATE ai_scanners SET name=$3,kind=$4,prompt=$5,enabled=$6,sample_rate=$7,updated_at=now() WHERE project_id=$1 AND id=$2").bind(input.project_id).bind(id).bind(name).bind(input.kind).bind(input.prompt.trim()).bind(input.enabled).bind(input.sample_rate.clamp(0.,1.)).execute(&self.pool).await?;
        self.get_scanner(input.project_id, id).await
    }
}
