//! Workspace HTTP routes (Phase 3 & Phase 4):
//! - Saved Insights, Dashboards, Annotations, Cohorts, Alerts + Simulation
//! - AI Scanners/Scouts (deterministic)
//!   with PII output gate, budget cap, and calibration ratings
//! - AI "What to watch" prioritized feed + AI Investigator chat
//! - `/api/v1/me` session/principal introspection
//! - Browser OIDC login (`/auth/config`, `/auth/login`, `/auth/callback`, `/auth/logout`)

use std::sync::LazyLock;

use axum::{
    Extension, Json, Router,
    extract::{Path, State, rejection::PathRejection},
    http::{HeaderMap, header},
    routing::{delete, get, post, put},
};
use regex::Regex;
use serde_json::{Value, json};
use turmeric_control::Principal;
use uuid::Uuid;

use crate::{AppState, Problem};

mod ai;
mod alerts;
mod objects;
mod oidc;

use ai::{
    ai_investigate, ai_watch_feed, create_scanner, delete_scanner, list_scanner_results,
    list_scanners, rate_scanner_result, run_scanner,
};
pub(crate) use ai::{build_ai_watch_feed, execute_scanner};
pub(crate) use alerts::run_simulate_alert;
use alerts::{
    create_alert, delete_alert, list_alert_events, list_alerts, simulate_alert, update_alert,
};
use objects::{
    create_annotation, create_cohort, create_dashboard, create_insight, delete_annotation,
    delete_cohort, delete_dashboard, delete_insight, list_annotations, list_cohorts,
    list_dashboards, list_insights, update_dashboard, update_insight,
};
use oidc::{oidc_callback, oidc_config, oidc_login, oidc_logout};

pub const OIDC_COOKIE_NAME: &str = "turmeric_session";

static EMAIL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b").expect("email regex")
});
static BEARER_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)\b(?:bearer\s+[A-Za-z0-9._~+/=-]{12,}|sk-[A-Za-z0-9]{16,}|ghp_[A-Za-z0-9]{20,})\b",
    )
    .expect("secret regex")
});
static CARD_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"\b(?:\d[ -]*?){13,19}\b").expect("card regex"));

/// PII output gate (spec §15): scrubs emails, bearer/API tokens, and card-like
/// digit runs from AI scanner outputs before storing or returning them.
pub fn scrub_pii(input: &str) -> (String, bool) {
    let s1 = EMAIL_RE.replace_all(input, "[REDACTED_EMAIL]");
    let s2 = BEARER_RE.replace_all(&s1, "[REDACTED_TOKEN]");
    let s3 = CARD_RE.replace_all(&s2, "[REDACTED_NUMBER]");
    let changed = s3.as_ref() != input;
    (s3.into_owned(), changed)
}

/// Protected routes mounted behind `require_bearer` (which also accepts the
/// HTTP-only `turmeric_session` OIDC cookie).
pub fn api_routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/me", get(get_me))
        // Saved insights
        .route(
            "/api/v1/projects/{project}/insights",
            get(list_insights).post(create_insight),
        )
        .route(
            "/api/v1/projects/{project}/insights/{id}",
            put(update_insight).delete(delete_insight),
        )
        // Dashboards
        .route(
            "/api/v1/projects/{project}/dashboards",
            get(list_dashboards).post(create_dashboard),
        )
        .route(
            "/api/v1/projects/{project}/dashboards/{id}",
            put(update_dashboard).delete(delete_dashboard),
        )
        // Annotations
        .route(
            "/api/v1/projects/{project}/annotations",
            get(list_annotations).post(create_annotation),
        )
        .route(
            "/api/v1/projects/{project}/annotations/{id}",
            delete(delete_annotation),
        )
        // Cohorts
        .route(
            "/api/v1/projects/{project}/cohorts",
            get(list_cohorts).post(create_cohort),
        )
        .route(
            "/api/v1/projects/{project}/cohorts/{id}",
            delete(delete_cohort),
        )
        // Alerts
        .route(
            "/api/v1/projects/{project}/alerts",
            get(list_alerts).post(create_alert),
        )
        .route(
            "/api/v1/projects/{project}/alerts/{id}",
            get(alerts::get_alert)
                .put(update_alert)
                .delete(delete_alert),
        )
        .route(
            "/api/v1/projects/{project}/alerts/{id}/simulate",
            post(simulate_alert),
        )
        .route(
            "/api/v1/projects/{project}/alert-events",
            get(list_alert_events),
        )
        // AI Scanners / Scouts
        .route(
            "/api/v1/projects/{project}/scanners",
            get(list_scanners).post(create_scanner),
        )
        .route(
            "/api/v1/projects/{project}/scanners/{id}",
            get(ai::get_scanner)
                .put(ai::update_scanner)
                .delete(delete_scanner),
        )
        .route(
            "/api/v1/projects/{project}/scanners/{id}/run",
            post(run_scanner),
        )
        .route(
            "/api/v1/projects/{project}/scanners/results",
            get(list_scanner_results),
        )
        .route(
            "/api/v1/projects/{project}/scanners/results/{id}/rate",
            post(rate_scanner_result),
        )
        // AI Scanners / Scouts (/ai/scanners OpenAPI aliases)
        .route(
            "/api/v1/projects/{project}/ai/scanners",
            get(list_scanners).post(create_scanner),
        )
        .route(
            "/api/v1/projects/{project}/ai/scanners/{id}",
            get(ai::get_scanner)
                .put(ai::update_scanner)
                .delete(delete_scanner),
        )
        .route(
            "/api/v1/projects/{project}/ai/scanners/{id}/run",
            post(run_scanner),
        )
        .route(
            "/api/v1/projects/{project}/ai/scanners/results",
            get(list_scanner_results),
        )
        .route(
            "/api/v1/projects/{project}/ai/scanners/results/{id}/rate",
            post(rate_scanner_result),
        )
        // AI Watch & Investigator
        .route("/api/v1/projects/{project}/ai/watch", get(ai_watch_feed))
        .route(
            "/api/v1/projects/{project}/ai/investigate",
            post(ai_investigate),
        )
}

/// Public browser OIDC routes (not behind `require_bearer`).
pub fn auth_routes() -> Router<AppState> {
    Router::new()
        .route("/auth/config", get(oidc_config))
        .route("/auth/login", get(oidc_login))
        .route("/auth/callback", get(oidc_callback))
        .route("/auth/logout", post(oidc_logout).get(oidc_logout))
}

fn parse_uuid(path: Result<Path<Uuid>, PathRejection>) -> Result<Uuid, Problem> {
    path.map(|Path(id)| id)
        .map_err(|error| Problem::bad_request(error.body_text()))
}

fn parse_uuid_pair(
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<(Uuid, Uuid), Problem> {
    path.map(|Path(pair)| pair)
        .map_err(|error| Problem::bad_request(error.body_text()))
}

pub(crate) fn actor_label_for_org(principal: &Principal, org_id: Uuid) -> String {
    match principal.actor_for_org(org_id) {
        turmeric_control::Actor::Platform => "platform".to_owned(),
        turmeric_control::Actor::Member(id) => format!("member:{id}"),
        turmeric_control::Actor::ServiceAccount(id) => format!("service-account:{id}"),
        turmeric_control::Actor::Workload(subject) => format!("workload:{subject}"),
    }
}

fn actor_label(principal: &Principal) -> String {
    match &principal.actor {
        turmeric_control::Actor::Platform => "platform".to_owned(),
        turmeric_control::Actor::Member(id) => format!("member:{id}"),
        turmeric_control::Actor::ServiceAccount(id) => format!("service-account:{id}"),
        turmeric_control::Actor::Workload(subject) => format!("workload:{subject}"),
    }
}

/// Extract the opaque browser session cookie if present on `Cookie` header.
pub(crate) fn extract_session_cookie(headers: &HeaderMap) -> Option<String> {
    let raw = headers.get(header::COOKIE)?.to_str().ok()?;
    for part in raw.split(';') {
        let trimmed = part.trim();
        if let Some(val) = trimmed.strip_prefix(&format!("{OIDC_COOKIE_NAME}="))
            && !val.is_empty()
        {
            return Some(val.to_owned());
        }
    }
    None
}

// ============================================================================
// /api/v1/me
// ============================================================================

async fn get_me(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
) -> Result<Json<Value>, Problem> {
    let projects = state
        .control
        .list_projects(principal.org, &principal)
        .await
        .unwrap_or_default();
    let project_list: Vec<Value> = projects
        .into_iter()
        .map(|p| {
            json!({
                "id": p.id,
                "org_id": p.org_id,
                "slug": p.slug,
                "name": p.name,
                "ch_project_id": p.ch_project_id,
            })
        })
        .collect();
    Ok(Json(json!({
        "org_id": principal.org,
        "actor": actor_label(&principal),
        "role": principal.role.as_str(),
        "projects": project_list,
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pii_output_gate_redacts_emails_tokens_and_cards() {
        let (out, changed) = scrub_pii(
            "User alice@example.com failed with Bearer abcdef1234567890 and card 4111-1111-1111-1111",
        );
        assert!(changed);
        assert!(!out.contains("alice@example.com"));
        assert!(!out.contains("abcdef1234567890"));
        assert!(!out.contains("4111-1111-1111-1111"));
        assert!(out.contains("[REDACTED_EMAIL]"));
        assert!(out.contains("[REDACTED_TOKEN]"));
        assert!(out.contains("[REDACTED_NUMBER]"));
    }
}
