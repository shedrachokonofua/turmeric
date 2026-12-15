//! Frontend debugging, session intelligence, errors, OTel trace join,
//! patterns, release comparison, people, web analytics, heatmaps, and
//! ingestion warnings HTTP endpoints (spec §12–§15).
//!
//! Every handler authenticates via Bearer principal + project resolution,
//! obtains the project's `ReadCapability` (enforcing ClickHouse row policies
//! and refusing restricted-surface bypasses), revalidates before returning,
//! and joins `otel.otel_traces` ONLY for `trace_id`s verified on rows
//! belonging to the authenticated project.

use axum::{
    Router,
    extract::{Path, rejection::PathRejection},
    routing::get,
};
use chrono::{DateTime, Duration, Utc};
use turmeric_control::{Principal, Project, Role, Scope};
use uuid::Uuid;

use crate::{AppState, Problem};

mod analytics;
mod errors;
mod sessions;

pub use analytics::{
    HeatmapQuery, PeopleQuery, PersonSummary, UxDiagnosticsQuery, WarningsQuery, WebAnalyticsQuery,
};
use analytics::{
    get_heatmaps, get_person, get_ux_diagnostics, get_web_analytics, list_people, list_warnings,
};
pub(crate) use analytics::{
    query_heatmaps, query_people, query_person, query_ux_diagnostics, query_warnings,
    query_web_analytics,
};
pub use errors::{
    ErrorGroup, ErrorIssueDetail, ErrorOccurrence, ErrorsFilter, PatternsQuery,
    ReleaseCompareQuery, TraceDetail,
};
use errors::{compare_releases, get_error_detail, get_trace, list_errors, list_patterns};
pub(crate) use errors::{
    query_error_detail, query_errors, query_patterns, query_release_compare, query_trace,
};
pub use sessions::SessionsFilter;
use sessions::{
    get_session, get_session_dossier, get_session_repro, get_session_root_cause, list_sessions,
};
pub(crate) use sessions::{load_session_bundle, query_sessions};

/// A session whose last event arrived within this window is reported `in_progress = true`.
const IN_PROGRESS_WINDOW_MINS: i64 = 30;
const MAX_LIST_LIMIT: u64 = 200;
const DEFAULT_LIST_LIMIT: u64 = 50;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/projects/{project}/sessions", get(list_sessions))
        .route(
            "/api/v1/projects/{project}/sessions/{session_id}",
            get(get_session),
        )
        .route(
            "/api/v1/projects/{project}/sessions/{session_id}/dossier",
            get(get_session_dossier),
        )
        .route(
            "/api/v1/projects/{project}/sessions/{session_id}/repro-bundle",
            get(get_session_repro),
        )
        .route(
            "/api/v1/projects/{project}/sessions/{session_id}/root-cause",
            get(get_session_root_cause),
        )
        .route("/api/v1/projects/{project}/errors", get(list_errors))
        .route(
            "/api/v1/projects/{project}/errors/{fingerprint}",
            get(get_error_detail),
        )
        .route(
            "/api/v1/projects/{project}/traces/{trace_id}",
            get(get_trace),
        )
        .route("/api/v1/projects/{project}/patterns", get(list_patterns))
        .route(
            "/api/v1/projects/{project}/releases/compare",
            get(compare_releases),
        )
        .route("/api/v1/projects/{project}/people", get(list_people))
        .route(
            "/api/v1/projects/{project}/people/{distinct_id}",
            get(get_person),
        )
        .route(
            "/api/v1/projects/{project}/web-analytics",
            get(get_web_analytics),
        )
        .route("/api/v1/projects/{project}/heatmaps", get(get_heatmaps))
        .route("/api/v1/projects/{project}/warnings", get(list_warnings))
        .route(
            "/api/v1/projects/{project}/ux-diagnostics",
            get(get_ux_diagnostics),
        )
}

fn parse_uuid(path: Result<Path<Uuid>, PathRejection>) -> Result<Uuid, Problem> {
    path.map(|Path(id)| id)
        .map_err(|error| Problem::bad_request(error.body_text()))
}

fn parse_uuid_str(
    path: Result<Path<(Uuid, String)>, PathRejection>,
) -> Result<(Uuid, String), Problem> {
    path.map(|Path(pair)| pair)
        .map_err(|error| Problem::bad_request(error.body_text()))
}

fn parse_window(
    since: Option<&str>,
    until: Option<&str>,
    default_hours: i64,
) -> Result<(DateTime<Utc>, DateTime<Utc>), Problem> {
    let now = Utc::now();
    let until_dt = match until {
        Some(raw) if !raw.is_empty() => DateTime::parse_from_rfc3339(raw)
            .map(|dt| dt.with_timezone(&Utc))
            .map_err(|_| Problem::bad_request("invalid RFC 3339 `until` timestamp"))?,
        _ => now,
    };
    let since_dt = match since {
        Some(raw) if !raw.is_empty() => DateTime::parse_from_rfc3339(raw)
            .map(|dt| dt.with_timezone(&Utc))
            .map_err(|_| Problem::bad_request("invalid RFC 3339 `since` timestamp"))?,
        _ => until_dt - Duration::hours(default_hours),
    };
    if since_dt >= until_dt {
        return Err(Problem::bad_request("`since` must be earlier than `until`"));
    }
    Ok((since_dt, until_dt))
}

fn map_ch_err(context: &'static str, error: clickhouse::error::Error) -> Problem {
    tracing::error!(error = %error, context, "debug API ClickHouse query failed");
    Problem::internal()
}

async fn resolve_unrestricted_reader(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
) -> Result<(Project, turmeric_chaccess::ReadCapability), Problem> {
    let project = state
        .control
        .resolve_project(project_id, principal, Role::Viewer, Scope::EventsRead)
        .await?;
    let reader = state.read_capability(&project, principal).await?;
    if reader.is_restricted() {
        return Err(Problem::restricted_operation());
    }
    Ok((project, reader))
}
