//! Frontend debugging, session intelligence, errors, OTel trace join,
//! patterns, release comparison, people, web analytics, heatmaps, and
//! ingestion warnings HTTP endpoints (spec §12–§15).
//!
//! Every handler authenticates via Bearer principal + project resolution,
//! obtains the project's `ReadCapability` (enforcing ClickHouse row policies
//! and refusing restricted-surface bypasses), revalidates before returning,
//! and joins `otel.otel_traces` ONLY for `trace_id`s verified on rows
//! belonging to the authenticated project.

use std::collections::{BTreeMap, BTreeSet};

use axum::{
    Extension, Json, Router,
    extract::{Path, Query, State, rejection::PathRejection},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use chrono::{DateTime, Duration, Utc};
use clickhouse::Row;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use turmeric_control::{Principal, Project, Role, Scope};
use turmeric_derive::{
    DebugError, DebugEvent, DebugNetwork, DebugSessionSummary, DebugTraceSpan, DebugVital,
    PatternCluster, ReleaseComparison, ReproBundle, RootCauseReport, SessionBundleInput,
    SessionDossier, WindowMetrics, analyze_root_cause, build_dossier, build_repro_bundle,
    cluster_messages, compare_windows,
};
use uuid::Uuid;

use crate::{AppState, Problem};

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

// ============================================================================
// 1. Sessions List & Detail
// ============================================================================

#[derive(Debug, Deserialize, Default)]
pub struct SessionsFilter {
    pub since: Option<String>,
    pub until: Option<String>,
    pub distinct_id: Option<String>,
    pub min_frustration: Option<u64>,
    pub min_notability: Option<u64>,
    pub has_errors: Option<bool>,
    pub has_replay: Option<bool>,
    pub in_progress: Option<bool>,
    pub url_contains: Option<String>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Row, Deserialize)]
struct SessionAggRow {
    session_id: String,
    distinct_id: String,
    start_ms: i64,
    end_ms: i64,
    event_count: u64,
    pageview_count: u64,
    autocapture_count: u64,
    error_count: u64,
    console_error_count: u64,
    network_count: u64,
    network_error_count: u64,
    frustration_weight: u64,
    poor_vital_count: u64,
    rageclick_count: u64,
    dead_click_count: u64,
    slow_click_count: u64,
    error_click_count: u64,
    api_error_click_count: u64,
    worst_lcp: f64,
    worst_inp: f64,
    worst_cls: f64,
    replay_chunks: u64,
    replay_bytes: u64,
    entry_url: String,
    exit_url: String,
}

impl SessionAggRow {
    fn into_summary(self, now: DateTime<Utc>) -> DebugSessionSummary {
        let start = DateTime::from_timestamp_millis(self.start_ms).unwrap_or(now);
        let end = DateTime::from_timestamp_millis(self.end_ms).unwrap_or(start);
        let duration_ms = (self.end_ms - self.start_ms).max(0);
        let frustration_score = self.frustration_weight.min(100);
        let notability = (self.frustration_weight
            + 20 * self.error_count
            + 5 * self.console_error_count
            + 10 * self.network_error_count
            + 10 * self.poor_vital_count)
            .min(100);
        let in_progress = (now - end).num_minutes() <= IN_PROGRESS_WINDOW_MINS;
        DebugSessionSummary {
            session_id: self.session_id,
            distinct_id: self.distinct_id,
            start,
            end,
            duration_ms,
            event_count: self.event_count,
            pageview_count: self.pageview_count,
            autocapture_count: self.autocapture_count,
            error_count: self.error_count,
            console_error_count: self.console_error_count,
            network_count: self.network_count,
            network_error_count: self.network_error_count,
            frustration_score,
            notability,
            rageclick_count: self.rageclick_count,
            dead_click_count: self.dead_click_count,
            slow_click_count: self.slow_click_count,
            error_click_count: self.error_click_count,
            api_error_click_count: self.api_error_click_count,
            worst_lcp: self.worst_lcp,
            worst_inp: self.worst_inp,
            worst_cls: self.worst_cls,
            replay_chunks: self.replay_chunks,
            replay_bytes: self.replay_bytes,
            entry_url: self.entry_url,
            exit_url: self.exit_url,
            in_progress,
        }
    }
}

const SESSION_SELECT_COLS: &str = "\
    session_id, \
    argMaxMerge(distinct_id) AS distinct_id, \
    toUnixTimestamp64Milli(minMerge(`start`)) AS start_ms, \
    toUnixTimestamp64Milli(maxMerge(`end`)) AS end_ms, \
    countMerge(event_count) AS event_count, \
    sumMerge(pageview_count) AS pageview_count, \
    sumMerge(autocapture_count) AS autocapture_count, \
    sumMerge(error_count) AS error_count, \
    sumMerge(console_error_count) AS console_error_count, \
    sumMerge(network_count) AS network_count, \
    sumMerge(network_error_count) AS network_error_count, \
    sumMerge(frustration_weight) AS frustration_weight, \
    sumMerge(poor_vital_count) AS poor_vital_count, \
    sumMerge(rageclick_count) AS rageclick_count, \
    sumMerge(dead_click_count) AS dead_click_count, \
    sumMerge(slow_click_count) AS slow_click_count, \
    sumMerge(error_click_count) AS error_click_count, \
    sumMerge(api_error_click_count) AS api_error_click_count, \
    maxMerge(worst_lcp) AS worst_lcp, \
    maxMerge(worst_inp) AS worst_inp, \
    maxMerge(worst_cls) AS worst_cls, \
    sumMerge(replay_chunks) AS replay_chunks, \
    sumMerge(replay_bytes) AS replay_bytes, \
    argMinMerge(entry_url) AS entry_url, \
    argMaxMerge(exit_url) AS exit_url";

pub(crate) async fn query_sessions(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    filter: &SessionsFilter,
) -> Result<Vec<DebugSessionSummary>, Problem> {
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;
    let (since, until) = parse_window(filter.since.as_deref(), filter.until.as_deref(), 24 * 7)?;
    let limit = filter
        .limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT);
    let offset = filter.offset.unwrap_or(0);
    let now = Utc::now();

    let mut having = vec!["end_ms >= ?".to_owned(), "start_ms <= ?".to_owned()];
    let distinct_id = filter.distinct_id.as_deref().unwrap_or("");
    if !distinct_id.is_empty() {
        having.push("distinct_id = ?".to_owned());
    }
    if let Some(min_f) = filter.min_frustration {
        having.push(format!("least(100, frustration_weight) >= {min_f}"));
    }
    if let Some(min_n) = filter.min_notability {
        having.push(format!(
            "least(100, frustration_weight + 20 * error_count + 5 * console_error_count + 10 * network_error_count + 10 * poor_vital_count) >= {min_n}"
        ));
    }
    if filter.has_errors == Some(true) {
        having.push(
            "(error_count > 0 OR console_error_count > 0 OR network_error_count > 0)".to_owned(),
        );
    }
    if filter.has_replay == Some(true) {
        having.push("replay_chunks > 0".to_owned());
    }
    if filter.in_progress == Some(true) {
        let cutoff = (now - Duration::minutes(IN_PROGRESS_WINDOW_MINS)).timestamp_millis();
        having.push(format!("end_ms >= {cutoff}"));
    }
    let url_contains = filter.url_contains.as_deref().unwrap_or("");
    if !url_contains.is_empty() {
        having.push("(positionCaseInsensitive(entry_url, ?) > 0 OR positionCaseInsensitive(exit_url, ?) > 0)".to_owned());
    }

    let sql = format!(
        "SELECT {SESSION_SELECT_COLS} \
         FROM turmeric.sessions \
         WHERE project_id = ? AND session_id != '' \
         GROUP BY session_id \
         HAVING {} \
         ORDER BY end_ms DESC \
         LIMIT {limit} OFFSET {offset}",
        having.join(" AND ")
    );

    let mut q = reader
        .client()
        .query(&sql)
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis());
    if !distinct_id.is_empty() {
        q = q.bind(distinct_id);
    }
    if !url_contains.is_empty() {
        q = q.bind(url_contains).bind(url_contains);
    }

    let rows: Vec<SessionAggRow> = q
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("list_sessions", e))?;
    state.revalidate_read(&project, principal, &reader).await?;
    Ok(rows.into_iter().map(|r| r.into_summary(now)).collect())
}

async fn list_sessions(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Query(filter): Query<SessionsFilter>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let sessions = query_sessions(&state, &principal, project_id, &filter).await?;
    Ok(Json(json!({ "sessions": sessions })))
}

#[derive(Row, Deserialize)]
struct EventRow {
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
    event: String,
    distinct_id: String,
    session_id: String,
    ts_ms: i64,
    properties: String,
    release: String,
    trace_id: String,
    span_id: String,
}

#[derive(Row, Deserialize)]
struct NetworkRow {
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
    ts_ms: i64,
    method: String,
    url: String,
    host: String,
    path: String,
    status: Option<u16>,
    initiator: String,
    duration: f64,
    request_headers: Vec<(String, String)>,
    response_headers: Vec<(String, String)>,
    request_body: String,
    response_body: String,
    trace_id: String,
    span_id: String,
    error: String,
}

#[derive(Row, Deserialize)]
struct ErrorRow {
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
    ts_ms: i64,
    kind: String,
    level: String,
    #[serde(rename = "type")]
    error_type: String,
    message: String,
    raw_stack: String,
    symbolicated_stack: String,
    fingerprint: String,
    args: String,
    release: String,
    url: String,
    trace_id: String,
}

#[derive(Row, Deserialize)]
struct VitalRow {
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
    ts_ms: i64,
    name: String,
    value: f64,
    rating: String,
    navigation_type: String,
    attribution: String,
    loaf_scripts: String,
    url: String,
    release: String,
}

#[derive(Row, Deserialize)]
struct OtelSpanRow {
    ts_ms: i64,
    trace_id: String,
    span_id: String,
    parent_span_id: String,
    service_name: String,
    span_name: String,
    span_kind: String,
    duration_ns: u64,
    status_code: String,
    status_message: String,
    attributes: Vec<(String, String)>,
}

async fn fetch_otel_spans_for_verified_traces(
    clickhouse: &clickhouse::Client,
    trace_ids: &BTreeSet<String>,
) -> Vec<DebugTraceSpan> {
    let valid: Vec<String> = trace_ids
        .iter()
        .filter(|id| !id.is_empty() && id.len() <= 64 && id.bytes().all(|b| b.is_ascii_hexdigit()))
        .take(25)
        .cloned()
        .collect();
    if valid.is_empty() {
        return Vec::new();
    }
    let res: Result<Vec<OtelSpanRow>, _> = clickhouse
        .query(
            "SELECT \
                toUnixTimestamp64Milli(Timestamp) AS ts_ms, \
                TraceId AS trace_id, \
                SpanId AS span_id, \
                ParentSpanId AS parent_span_id, \
                ServiceName AS service_name, \
                SpanName AS span_name, \
                SpanKind AS span_kind, \
                Duration AS duration_ns, \
                StatusCode AS status_code, \
                StatusMessage AS status_message, \
                mapKeys(SpanAttributes) AS _k_unused, \
                SpanAttributes AS attributes \
             FROM otel.otel_traces \
             WHERE TraceId IN ? \
             ORDER BY Timestamp ASC \
             LIMIT 500",
        )
        .bind(&valid)
        .fetch_all()
        .await;

    // Fallback without unused helper column (ClickHouse Row binds by column name).
    let rows = match res {
        Ok(rows) => rows,
        Err(_) => clickhouse
            .query(
                "SELECT \
                    toUnixTimestamp64Milli(Timestamp) AS ts_ms, \
                    TraceId AS trace_id, \
                    SpanId AS span_id, \
                    ParentSpanId AS parent_span_id, \
                    ServiceName AS service_name, \
                    SpanName AS span_name, \
                    SpanKind AS span_kind, \
                    Duration AS duration_ns, \
                    StatusCode AS status_code, \
                    StatusMessage AS status_message, \
                    SpanAttributes AS attributes \
                 FROM otel.otel_traces \
                 WHERE TraceId IN ? \
                 ORDER BY Timestamp ASC \
                 LIMIT 500",
            )
            .bind(&valid)
            .fetch_all()
            .await
            .unwrap_or_else(|e| {
                tracing::debug!(error = %e, "otel.otel_traces lookup skipped or unavailable");
                Vec::new()
            }),
    };

    rows.into_iter()
        .map(|r| DebugTraceSpan {
            timestamp: DateTime::from_timestamp_millis(r.ts_ms).unwrap_or_else(Utc::now),
            trace_id: r.trace_id,
            span_id: r.span_id,
            parent_span_id: r.parent_span_id,
            service_name: r.service_name,
            span_name: r.span_name,
            span_kind: r.span_kind,
            duration_ms: r.duration_ns as f64 / 1_000_000.0,
            status_code: r.status_code,
            status_message: r.status_message,
            attributes: r.attributes.into_iter().collect(),
        })
        .collect()
}

pub(crate) async fn load_session_bundle(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    session_id: &str,
) -> Result<SessionBundleInput, Problem> {
    if session_id.is_empty() || session_id.len() > 256 {
        return Err(Problem::bad_request("invalid session_id"));
    }
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;
    let now = Utc::now();

    let summary_sql = format!(
        "SELECT {SESSION_SELECT_COLS} \
         FROM turmeric.sessions \
         WHERE project_id = ? AND session_id = ? \
         GROUP BY session_id \
         LIMIT 1"
    );
    let summary_row: Option<SessionAggRow> = reader
        .client()
        .query(&summary_sql)
        .bind(&project.ch_project_id)
        .bind(session_id)
        .fetch_optional()
        .await
        .map_err(|e| map_ch_err("session_summary", e))?;
    let Some(summary_row) = summary_row else {
        return Err(Problem::not_found());
    };
    let summary = summary_row.into_summary(now);

    let event_rows: Vec<EventRow> = reader
        .client()
        .query(
            "SELECT uuid, event, distinct_id, session_id, toUnixTimestamp64Milli(ts) AS ts_ms, \
                    properties, release, trace_id, span_id \
             FROM turmeric.events \
             WHERE project_id = ? AND session_id = ? \
             ORDER BY ts ASC \
             LIMIT 500",
        )
        .bind(&project.ch_project_id)
        .bind(session_id)
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("session_events", e))?;

    let mut net_rows: Vec<NetworkRow> = reader
        .client()
        .query(
            "SELECT uuid, toUnixTimestamp64Milli(ts) AS ts_ms, method, url, host, path, status, \
                    initiator, duration, request_headers, response_headers, request_body, \
                    response_body, trace_id, span_id, error \
             FROM turmeric.network \
             WHERE project_id = ? AND session_id = ? \
             ORDER BY (coalesce(status, 0) >= 400 OR error != '') DESC, ts ASC \
             LIMIT 500",
        )
        .bind(&project.ch_project_id)
        .bind(session_id)
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("session_network", e))?;
    net_rows.sort_by_key(|row| row.ts_ms);

    let err_rows: Vec<ErrorRow> = reader
        .client()
        .query(
            "SELECT uuid, toUnixTimestamp64Milli(ts) AS ts_ms, kind, level, type, message, \
                    raw_stack, symbolicated_stack, fingerprint, args, release, url, trace_id \
             FROM turmeric.errors \
             WHERE project_id = ? AND session_id = ? \
             ORDER BY ts ASC \
             LIMIT 200",
        )
        .bind(&project.ch_project_id)
        .bind(session_id)
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("session_errors", e))?;

    let vital_rows: Vec<VitalRow> = reader
        .client()
        .query(
            "SELECT uuid, toUnixTimestamp64Milli(ts) AS ts_ms, name, value, rating, \
                    navigation_type, attribution, loaf_scripts, url, release \
             FROM turmeric.vitals \
             WHERE project_id = ? AND session_id = ? \
             ORDER BY ts ASC \
             LIMIT 100",
        )
        .bind(&project.ch_project_id)
        .bind(session_id)
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("session_vitals", e))?;

    state.revalidate_read(&project, principal, &reader).await?;

    let mut trace_ids = BTreeSet::new();
    let events: Vec<DebugEvent> = event_rows
        .into_iter()
        .map(|r| {
            if !r.trace_id.is_empty() {
                trace_ids.insert(r.trace_id.clone());
            }
            DebugEvent {
                uuid: r.uuid,
                event: r.event,
                distinct_id: r.distinct_id,
                session_id: r.session_id,
                ts: DateTime::from_timestamp_millis(r.ts_ms).unwrap_or(now),
                properties: serde_json::from_str(&r.properties).unwrap_or(Value::Null),
                release: r.release,
                trace_id: r.trace_id,
                span_id: r.span_id,
            }
        })
        .collect();

    let network: Vec<DebugNetwork> = net_rows
        .into_iter()
        .map(|r| {
            if !r.trace_id.is_empty() {
                trace_ids.insert(r.trace_id.clone());
            }
            DebugNetwork {
                uuid: r.uuid,
                ts: DateTime::from_timestamp_millis(r.ts_ms).unwrap_or(now),
                method: r.method,
                url: r.url,
                host: r.host,
                path: r.path,
                status: r.status,
                initiator: r.initiator,
                duration_ms: r.duration,
                request_headers: r.request_headers.into_iter().collect(),
                response_headers: r.response_headers.into_iter().collect(),
                request_body: r.request_body,
                response_body: r.response_body,
                trace_id: r.trace_id,
                span_id: r.span_id,
                error: r.error,
            }
        })
        .collect();

    let errors: Vec<DebugError> = err_rows
        .into_iter()
        .map(|r| {
            if !r.trace_id.is_empty() {
                trace_ids.insert(r.trace_id.clone());
            }
            DebugError {
                uuid: r.uuid,
                ts: DateTime::from_timestamp_millis(r.ts_ms).unwrap_or(now),
                kind: r.kind,
                level: r.level,
                error_type: r.error_type,
                message: r.message,
                raw_stack: r.raw_stack,
                symbolicated_stack: r.symbolicated_stack,
                fingerprint: r.fingerprint,
                args: r.args,
                release: r.release,
                url: r.url,
                trace_id: r.trace_id,
            }
        })
        .collect();

    let vitals: Vec<DebugVital> = vital_rows
        .into_iter()
        .map(|r| DebugVital {
            uuid: r.uuid,
            ts: DateTime::from_timestamp_millis(r.ts_ms).unwrap_or(now),
            name: r.name,
            value: r.value,
            rating: r.rating,
            navigation_type: r.navigation_type,
            attribution: r.attribution,
            loaf_scripts: r.loaf_scripts,
            url: r.url,
            release: r.release,
        })
        .collect();

    let traces = fetch_otel_spans_for_verified_traces(&state.clickhouse, &trace_ids).await;

    Ok(SessionBundleInput {
        project_id: project.id,
        project_slug: project.slug,
        summary,
        events,
        network,
        errors,
        vitals,
        traces,
    })
}

#[derive(Serialize)]
struct SessionDetailResponse {
    summary: DebugSessionSummary,
    events: Vec<DebugEvent>,
    network: Vec<DebugNetwork>,
    errors: Vec<DebugError>,
    vitals: Vec<DebugVital>,
    traces: Vec<DebugTraceSpan>,
}

async fn get_session(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, String)>, PathRejection>,
) -> Result<Json<SessionDetailResponse>, Problem> {
    let (project_id, session_id) = parse_uuid_str(path)?;
    let bundle = load_session_bundle(&state, &principal, project_id, &session_id).await?;
    Ok(Json(SessionDetailResponse {
        summary: bundle.summary,
        events: bundle.events,
        network: bundle.network,
        errors: bundle.errors,
        vitals: bundle.vitals,
        traces: bundle.traces,
    }))
}

#[derive(Debug, Deserialize, Default)]
struct DossierQuery {
    format: Option<String>,
}

async fn get_session_dossier(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, String)>, PathRejection>,
    Query(query): Query<DossierQuery>,
) -> Result<Response, Problem> {
    let (project_id, session_id) = parse_uuid_str(path)?;
    let bundle = load_session_bundle(&state, &principal, project_id, &session_id).await?;
    let dossier: SessionDossier = build_dossier(&bundle);
    if query.format.as_deref() == Some("markdown") {
        return Ok((
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/markdown; charset=utf-8")],
            dossier.markdown,
        )
            .into_response());
    }
    Ok(Json(dossier).into_response())
}

async fn get_session_repro(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, String)>, PathRejection>,
) -> Result<Json<ReproBundle>, Problem> {
    let (project_id, session_id) = parse_uuid_str(path)?;
    let bundle = load_session_bundle(&state, &principal, project_id, &session_id).await?;
    Ok(Json(build_repro_bundle(&bundle, Utc::now())))
}

async fn get_session_root_cause(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, String)>, PathRejection>,
) -> Result<Json<RootCauseReport>, Problem> {
    let (project_id, session_id) = parse_uuid_str(path)?;
    let bundle = load_session_bundle(&state, &principal, project_id, &session_id).await?;
    Ok(Json(analyze_root_cause(&bundle)))
}

// ============================================================================
// 2. Errors Inbox & Fingerprinted Issue Detail
// ============================================================================

#[derive(Debug, Deserialize, Default)]
pub struct ErrorsFilter {
    pub since: Option<String>,
    pub until: Option<String>,
    pub release: Option<String>,
    pub kind: Option<String>,
    pub level: Option<String>,
    pub search: Option<String>,
    pub limit: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ErrorGroup {
    pub fingerprint: String,
    pub kind: String,
    pub level: String,
    pub error_type: String,
    pub message: String,
    pub count: u64,
    pub sessions_affected: u64,
    pub users_affected: u64,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
    pub releases: Vec<String>,
    pub sample_session_id: String,
    pub sample_url: String,
}

#[derive(Row, Deserialize)]
struct ErrorGroupRow {
    fingerprint: String,
    kind: String,
    level: String,
    error_type: String,
    message: String,
    count: u64,
    sessions_affected: u64,
    users_affected: u64,
    first_seen_ms: i64,
    last_seen_ms: i64,
    releases: Vec<String>,
    sample_session_id: String,
    sample_url: String,
}

pub(crate) async fn query_errors(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    filter: &ErrorsFilter,
) -> Result<Vec<ErrorGroup>, Problem> {
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;
    let (since, until) = parse_window(filter.since.as_deref(), filter.until.as_deref(), 24 * 7)?;
    let limit = filter
        .limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT);

    let mut clauses = vec![
        "project_id = ?".to_owned(),
        "ts >= fromUnixTimestamp64Milli(?)".to_owned(),
        "ts < fromUnixTimestamp64Milli(?)".to_owned(),
        "fingerprint != ''".to_owned(),
    ];
    let release = filter.release.as_deref().unwrap_or("");
    let kind = filter.kind.as_deref().unwrap_or("");
    let level = filter.level.as_deref().unwrap_or("");
    let search = filter.search.as_deref().unwrap_or("");
    if !release.is_empty() {
        clauses.push("release = ?".to_owned());
    }
    if !kind.is_empty() {
        clauses.push("kind = ?".to_owned());
    }
    if !level.is_empty() {
        clauses.push("level = ?".to_owned());
    }
    if !search.is_empty() {
        clauses.push(
            "(positionCaseInsensitive(message, ?) > 0 OR positionCaseInsensitive(type, ?) > 0)"
                .to_owned(),
        );
    }

    let sql = format!(
        "SELECT \
            fingerprint, \
            argMax(kind, ts) AS kind, \
            argMax(level, ts) AS level, \
            argMax(type, ts) AS error_type, \
            argMax(message, ts) AS message, \
            sum(toUInt64(count)) AS count, \
            uniqExact(session_id) AS sessions_affected, \
            uniqExact(distinct_id) AS users_affected, \
            toUnixTimestamp64Milli(min(ts)) AS first_seen_ms, \
            toUnixTimestamp64Milli(max(ts)) AS last_seen_ms, \
            arrayFilter(x -> x != '', groupUniqArray(10)(release)) AS releases, \
            argMax(session_id, ts) AS sample_session_id, \
            argMax(url, ts) AS sample_url \
         FROM turmeric.errors \
         WHERE {} \
         GROUP BY fingerprint \
         ORDER BY count DESC, last_seen_ms DESC \
         LIMIT {limit}",
        clauses.join(" AND ")
    );

    let mut q = reader
        .client()
        .query(&sql)
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis());
    if !release.is_empty() {
        q = q.bind(release);
    }
    if !kind.is_empty() {
        q = q.bind(kind);
    }
    if !level.is_empty() {
        q = q.bind(level);
    }
    if !search.is_empty() {
        q = q.bind(search).bind(search);
    }

    let rows: Vec<ErrorGroupRow> = q
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("list_errors", e))?;
    state.revalidate_read(&project, principal, &reader).await?;
    let now = Utc::now();
    Ok(rows
        .into_iter()
        .map(|r| ErrorGroup {
            fingerprint: r.fingerprint,
            kind: r.kind,
            level: r.level,
            error_type: r.error_type,
            message: r.message,
            count: r.count,
            sessions_affected: r.sessions_affected,
            users_affected: r.users_affected,
            first_seen: DateTime::from_timestamp_millis(r.first_seen_ms).unwrap_or(now),
            last_seen: DateTime::from_timestamp_millis(r.last_seen_ms).unwrap_or(now),
            releases: r.releases,
            sample_session_id: r.sample_session_id,
            sample_url: r.sample_url,
        })
        .collect())
}

async fn list_errors(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Query(filter): Query<ErrorsFilter>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let errors = query_errors(&state, &principal, project_id, &filter).await?;
    Ok(Json(json!({ "errors": errors })))
}

#[derive(Debug, Serialize)]
pub struct ErrorOccurrence {
    pub uuid: Uuid,
    pub session_id: String,
    pub distinct_id: String,
    pub ts: DateTime<Utc>,
    pub kind: String,
    pub level: String,
    pub error_type: String,
    pub message: String,
    pub raw_stack: String,
    pub symbolicated_stack: String,
    pub release: String,
    pub url: String,
    pub trace_id: String,
    pub count: u32,
}

#[derive(Row, Deserialize)]
struct ErrorOccRow {
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
    session_id: String,
    distinct_id: String,
    ts_ms: i64,
    kind: String,
    level: String,
    #[serde(rename = "type")]
    error_type: String,
    message: String,
    raw_stack: String,
    symbolicated_stack: String,
    release: String,
    url: String,
    trace_id: String,
    count: u32,
}

#[derive(Debug, Serialize)]
pub struct ErrorIssueDetail {
    pub issue: ErrorGroup,
    pub occurrences: Vec<ErrorOccurrence>,
}

pub(crate) async fn query_error_detail(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    fingerprint: &str,
) -> Result<ErrorIssueDetail, Problem> {
    if fingerprint.is_empty() || fingerprint.len() > 256 {
        return Err(Problem::bad_request("invalid fingerprint"));
    }
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;
    let group: Option<ErrorGroupRow> = reader
        .client()
        .query(
            "SELECT \
                fingerprint, \
                argMax(kind, ts) AS kind, \
                argMax(level, ts) AS level, \
                argMax(type, ts) AS error_type, \
                argMax(message, ts) AS message, \
                sum(toUInt64(count)) AS count, \
                uniqExact(session_id) AS sessions_affected, \
                uniqExact(distinct_id) AS users_affected, \
                toUnixTimestamp64Milli(min(ts)) AS first_seen_ms, \
                toUnixTimestamp64Milli(max(ts)) AS last_seen_ms, \
                arrayFilter(x -> x != '', groupUniqArray(20)(release)) AS releases, \
                argMax(session_id, ts) AS sample_session_id, \
                argMax(url, ts) AS sample_url \
             FROM turmeric.errors \
             WHERE project_id = ? AND fingerprint = ? \
             GROUP BY fingerprint \
             LIMIT 1",
        )
        .bind(&project.ch_project_id)
        .bind(fingerprint)
        .fetch_optional()
        .await
        .map_err(|e| map_ch_err("error_detail_group", e))?;
    let Some(r) = group else {
        return Err(Problem::not_found());
    };

    let occs: Vec<ErrorOccRow> = reader
        .client()
        .query(
            "SELECT uuid, session_id, distinct_id, toUnixTimestamp64Milli(ts) AS ts_ms, \
                    kind, level, type, message, raw_stack, symbolicated_stack, \
                    release, url, trace_id, count \
             FROM turmeric.errors \
             WHERE project_id = ? AND fingerprint = ? \
             ORDER BY ts DESC \
             LIMIT 50",
        )
        .bind(&project.ch_project_id)
        .bind(fingerprint)
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("error_detail_occurrences", e))?;

    state.revalidate_read(&project, principal, &reader).await?;
    let now = Utc::now();
    Ok(ErrorIssueDetail {
        issue: ErrorGroup {
            fingerprint: r.fingerprint,
            kind: r.kind,
            level: r.level,
            error_type: r.error_type,
            message: r.message,
            count: r.count,
            sessions_affected: r.sessions_affected,
            users_affected: r.users_affected,
            first_seen: DateTime::from_timestamp_millis(r.first_seen_ms).unwrap_or(now),
            last_seen: DateTime::from_timestamp_millis(r.last_seen_ms).unwrap_or(now),
            releases: r.releases,
            sample_session_id: r.sample_session_id,
            sample_url: r.sample_url,
        },
        occurrences: occs
            .into_iter()
            .map(|o| ErrorOccurrence {
                uuid: o.uuid,
                session_id: o.session_id,
                distinct_id: o.distinct_id,
                ts: DateTime::from_timestamp_millis(o.ts_ms).unwrap_or(now),
                kind: o.kind,
                level: o.level,
                error_type: o.error_type,
                message: o.message,
                raw_stack: o.raw_stack,
                symbolicated_stack: o.symbolicated_stack,
                release: o.release,
                url: o.url,
                trace_id: o.trace_id,
                count: o.count,
            })
            .collect(),
    })
}

async fn get_error_detail(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, String)>, PathRejection>,
) -> Result<Json<ErrorIssueDetail>, Problem> {
    let (project_id, fingerprint) = parse_uuid_str(path)?;
    Ok(Json(
        query_error_detail(&state, &principal, project_id, &fingerprint).await?,
    ))
}

// ============================================================================
// 3. Tenant-Verified OTel Trace Waterfall
// ============================================================================

#[derive(Debug, Serialize)]
pub struct TraceDetail {
    pub trace_id: String,
    pub sessions: Vec<String>,
    pub spans: Vec<DebugTraceSpan>,
}

#[derive(Row, Deserialize)]
struct SessionIdRow {
    session_id: String,
}

pub(crate) async fn query_trace(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    trace_id: &str,
) -> Result<TraceDetail, Problem> {
    if trace_id.is_empty()
        || trace_id.len() > 64
        || !trace_id.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return Err(Problem::bad_request("invalid trace_id"));
    }
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;

    let mut sessions = BTreeSet::new();
    for table in ["turmeric.network", "turmeric.events", "turmeric.errors"] {
        let rows: Vec<SessionIdRow> = reader
            .client()
            .query(&format!(
                "SELECT DISTINCT session_id FROM {table} WHERE project_id = ? AND trace_id = ? LIMIT 20"
            ))
            .bind(&project.ch_project_id)
            .bind(trace_id)
            .fetch_all()
            .await
            .map_err(|e| map_ch_err("trace_ownership_check", e))?;
        for r in rows {
            if !r.session_id.is_empty() {
                sessions.insert(r.session_id);
            }
        }
    }
    state.revalidate_read(&project, principal, &reader).await?;
    if sessions.is_empty() {
        return Err(Problem::not_found());
    }

    let mut set = BTreeSet::new();
    set.insert(trace_id.to_owned());
    let spans = fetch_otel_spans_for_verified_traces(&state.clickhouse, &set).await;
    Ok(TraceDetail {
        trace_id: trace_id.to_owned(),
        sessions: sessions.into_iter().collect(),
        spans,
    })
}

async fn get_trace(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, String)>, PathRejection>,
) -> Result<Json<TraceDetail>, Problem> {
    let (project_id, trace_id) = parse_uuid_str(path)?;
    Ok(Json(
        query_trace(&state, &principal, project_id, &trace_id).await?,
    ))
}

// ============================================================================
// 4. Patterns (Drain3 Template Clustering)
// ============================================================================

#[derive(Debug, Deserialize, Default)]
pub struct PatternsQuery {
    pub source: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Row, Deserialize)]
struct MessageSessionRow {
    msg: String,
    session_id: String,
}

pub(crate) async fn query_patterns(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    params: &PatternsQuery,
) -> Result<Vec<PatternCluster>, Problem> {
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;
    let (since, until) = parse_window(params.since.as_deref(), params.until.as_deref(), 24 * 7)?;
    let source = params.source.as_deref().unwrap_or("errors");
    let limit = params.limit.unwrap_or(30).clamp(1, 100);

    let sql = match source {
        "errors" => {
            "SELECT message AS msg, session_id FROM turmeric.errors \
             WHERE project_id = ? AND kind != 'console' \
               AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?) \
             ORDER BY ts DESC LIMIT 5000"
        }
        "console" => {
            "SELECT message AS msg, session_id FROM turmeric.errors \
             WHERE project_id = ? AND kind = 'console' \
               AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?) \
             ORDER BY ts DESC LIMIT 5000"
        }
        "network" => {
            "SELECT concat(method, ' ', path, ' -> ', toString(ifNull(status, 0)), ' ', error) AS msg, session_id \
             FROM turmeric.network \
             WHERE project_id = ? AND (ifNull(status >= 400, false) OR error != '') \
               AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?) \
             ORDER BY ts DESC LIMIT 5000"
        }
        _ => {
            return Err(Problem::bad_request(
                "source must be errors, console, or network",
            ));
        }
    };

    let rows: Vec<MessageSessionRow> = reader
        .client()
        .query(sql)
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("patterns", e))?;
    state.revalidate_read(&project, principal, &reader).await?;

    let pairs: Vec<(&str, &str)> = rows
        .iter()
        .map(|r| (r.msg.as_str(), r.session_id.as_str()))
        .collect();
    Ok(cluster_messages(pairs, limit))
}

async fn list_patterns(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Query(params): Query<PatternsQuery>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let patterns = query_patterns(&state, &principal, project_id, &params).await?;
    Ok(Json(json!({ "patterns": patterns })))
}

// ============================================================================
// 5. Release Guard / Window Comparison
// ============================================================================

#[derive(Debug, Deserialize, Default)]
pub struct ReleaseCompareQuery {
    pub baseline_release: Option<String>,
    pub candidate_release: Option<String>,
    pub baseline_since: Option<String>,
    pub baseline_until: Option<String>,
    pub candidate_since: Option<String>,
    pub candidate_until: Option<String>,
}

#[derive(Row, Deserialize)]
struct WindowSessionStats {
    sessions: u64,
    error_sessions: u64,
    total_errors: u64,
    network_errors: u64,
    avg_frustration: f64,
    p75_lcp: f64,
    p75_inp: f64,
    p75_cls: f64,
}

#[derive(Row, Deserialize)]
struct FpCountRow {
    fingerprint: String,
    cnt: u64,
    sample_msg: String,
}

async fn load_window_metrics(
    client: &clickhouse::Client,
    ch_project: &str,
    label: String,
    since: DateTime<Utc>,
    until: DateTime<Utc>,
    release: Option<&str>,
) -> Result<WindowMetrics, Problem> {
    let rel_filter = if release.is_some() {
        " AND session_id IN (SELECT DISTINCT session_id FROM turmeric.events WHERE project_id = ? AND release = ?)"
    } else {
        ""
    };
    let sql = format!(
        "SELECT \
            count() AS sessions, \
            countIf(error_count > 0) AS error_sessions, \
            sum(error_count) AS total_errors, \
            sum(network_error_count) AS network_errors, \
            ifNull(avg(least(100, frustration_weight)), 0.0) AS avg_frustration, \
            ifNull(quantileIf(0.75)(worst_lcp, worst_lcp > 0), 0.0) AS p75_lcp, \
            ifNull(quantileIf(0.75)(worst_inp, worst_inp > 0), 0.0) AS p75_inp, \
            ifNull(quantileIf(0.75)(worst_cls, worst_cls > 0), 0.0) AS p75_cls \
         FROM ( \
            SELECT session_id, \
                toUnixTimestamp64Milli(minMerge(`start`)) AS start_ms, \
                toUnixTimestamp64Milli(maxMerge(`end`)) AS end_ms, \
                sumMerge(error_count) AS error_count, \
                sumMerge(network_error_count) AS network_error_count, \
                sumMerge(frustration_weight) AS frustration_weight, \
                maxMerge(worst_lcp) AS worst_lcp, \
                maxMerge(worst_inp) AS worst_inp, \
                maxMerge(worst_cls) AS worst_cls \
            FROM turmeric.sessions \
            WHERE project_id = ?{rel_filter} \
            GROUP BY session_id \
            HAVING end_ms >= ? AND start_ms < ? \
         )"
    );
    let mut q = client.query(&sql).bind(ch_project);
    if let Some(rel) = release {
        q = q.bind(ch_project).bind(rel);
    }
    let stats: WindowSessionStats = q
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_one()
        .await
        .map_err(|e| map_ch_err("window_session_stats", e))?;

    let fp_sql = if release.is_some() {
        "SELECT fingerprint, sum(toUInt64(count)) AS cnt, argMax(message, ts) AS sample_msg FROM turmeric.errors \
         WHERE project_id = ? AND release = ? AND fingerprint != '' \
           AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?) \
         GROUP BY fingerprint ORDER BY cnt DESC LIMIT 100"
    } else {
        "SELECT fingerprint, sum(toUInt64(count)) AS cnt, argMax(message, ts) AS sample_msg FROM turmeric.errors \
         WHERE project_id = ? AND fingerprint != '' \
           AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?) \
         GROUP BY fingerprint ORDER BY cnt DESC LIMIT 100"
    };
    let mut fq = client.query(fp_sql).bind(ch_project);
    if let Some(rel) = release {
        fq = fq.bind(rel);
    }
    let fp_rows: Vec<FpCountRow> = fq
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("window_error_fps", e))?;

    let mut error_fingerprints = BTreeMap::new();
    for r in fp_rows {
        error_fingerprints.insert(r.fingerprint, (r.cnt, r.sample_msg));
    }

    Ok(WindowMetrics {
        label,
        sessions: stats.sessions,
        error_sessions: stats.error_sessions,
        total_errors: stats.total_errors,
        network_errors: stats.network_errors,
        avg_frustration: if stats.avg_frustration.is_finite() {
            stats.avg_frustration
        } else {
            0.0
        },
        p75_lcp_ms: if stats.p75_lcp.is_finite() {
            stats.p75_lcp
        } else {
            0.0
        },
        p75_inp_ms: if stats.p75_inp.is_finite() {
            stats.p75_inp
        } else {
            0.0
        },
        p75_cls: if stats.p75_cls.is_finite() {
            stats.p75_cls
        } else {
            0.0
        },
        error_fingerprints,
    })
}

pub(crate) async fn query_release_compare(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    params: &ReleaseCompareQuery,
) -> Result<ReleaseComparison, Problem> {
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;
    let now = Utc::now();
    let (cand_since, cand_until) = match (
        params.candidate_since.as_deref(),
        params.candidate_until.as_deref(),
    ) {
        (Some(_), _) | (_, Some(_)) => parse_window(
            params.candidate_since.as_deref(),
            params.candidate_until.as_deref(),
            24,
        )?,
        (None, None) => (now - Duration::hours(24), now),
    };
    let window_len = cand_until - cand_since;
    let (base_since, base_until) = match (
        params.baseline_since.as_deref(),
        params.baseline_until.as_deref(),
    ) {
        (Some(_), _) | (_, Some(_)) => parse_window(
            params.baseline_since.as_deref(),
            params.baseline_until.as_deref(),
            24,
        )?,
        (None, None) => (cand_since - window_len, cand_since),
    };

    let base_label = params
        .baseline_release
        .clone()
        .unwrap_or_else(|| format!("{}..{}", base_since.to_rfc3339(), base_until.to_rfc3339()));
    let cand_label = params
        .candidate_release
        .clone()
        .unwrap_or_else(|| format!("{}..{}", cand_since.to_rfc3339(), cand_until.to_rfc3339()));

    let baseline = load_window_metrics(
        reader.client(),
        &project.ch_project_id,
        base_label,
        base_since,
        base_until,
        params.baseline_release.as_deref().filter(|s| !s.is_empty()),
    )
    .await?;
    let candidate = load_window_metrics(
        reader.client(),
        &project.ch_project_id,
        cand_label,
        cand_since,
        cand_until,
        params
            .candidate_release
            .as_deref()
            .filter(|s| !s.is_empty()),
    )
    .await?;
    state.revalidate_read(&project, principal, &reader).await?;
    Ok(compare_windows(baseline, candidate))
}

async fn compare_releases(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Query(params): Query<ReleaseCompareQuery>,
) -> Result<Json<ReleaseComparison>, Problem> {
    let project_id = parse_uuid(path)?;
    Ok(Json(
        query_release_compare(&state, &principal, project_id, &params).await?,
    ))
}

// ============================================================================
// 6. People & Profiles
// ============================================================================

#[derive(Debug, Deserialize, Default)]
pub struct PeopleQuery {
    pub search: Option<String>,
    pub limit: Option<u64>,
    pub offset: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct PersonSummary {
    pub distinct_id: String,
    pub properties: Value,
    pub event_count: u64,
    pub session_count: u64,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
}

#[derive(Row, Deserialize)]
struct PersonRow {
    distinct_id: String,
    props: String,
    event_count: u64,
    session_count: u64,
    first_seen_ms: i64,
    last_seen_ms: i64,
}

pub(crate) async fn query_people(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    params: &PeopleQuery,
) -> Result<Vec<PersonSummary>, Problem> {
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;
    let limit = params
        .limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT);
    let offset = params.offset.unwrap_or(0);
    let search = params.search.as_deref().unwrap_or("");
    let search_clause = if search.is_empty() {
        ""
    } else {
        " AND (positionCaseInsensitive(distinct_id, ?) > 0 OR positionCaseInsensitive(person_properties, ?) > 0)"
    };
    let sql = format!(
        "SELECT \
            distinct_id, \
            argMaxIf(person_properties, ts, person_properties != '{{}}') AS props, \
            count() AS event_count, \
            uniqExact(session_id) AS session_count, \
            toUnixTimestamp64Milli(min(ts)) AS first_seen_ms, \
            toUnixTimestamp64Milli(max(ts)) AS last_seen_ms \
         FROM turmeric.events \
         WHERE project_id = ? AND distinct_id != ''{search_clause} \
         GROUP BY distinct_id \
         ORDER BY last_seen_ms DESC \
         LIMIT {limit} OFFSET {offset}"
    );
    let mut q = reader.client().query(&sql).bind(&project.ch_project_id);
    if !search.is_empty() {
        q = q.bind(search).bind(search);
    }
    let rows: Vec<PersonRow> = q
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("list_people", e))?;
    state.revalidate_read(&project, principal, &reader).await?;
    let now = Utc::now();
    Ok(rows
        .into_iter()
        .map(|r| PersonSummary {
            distinct_id: r.distinct_id,
            properties: serde_json::from_str(&r.props).unwrap_or_else(|_| json!({})),
            event_count: r.event_count,
            session_count: r.session_count,
            first_seen: DateTime::from_timestamp_millis(r.first_seen_ms).unwrap_or(now),
            last_seen: DateTime::from_timestamp_millis(r.last_seen_ms).unwrap_or(now),
        })
        .collect())
}

async fn list_people(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Query(params): Query<PeopleQuery>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let people = query_people(&state, &principal, project_id, &params).await?;
    Ok(Json(json!({ "people": people })))
}

pub(crate) async fn query_person(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    distinct_id: &str,
) -> Result<Value, Problem> {
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;

    let row: Option<PersonRow> = reader
        .client()
        .query(
            "SELECT \
                distinct_id, \
                argMaxIf(person_properties, ts, person_properties != '{}') AS props, \
                count() AS event_count, \
                uniqExact(session_id) AS session_count, \
                toUnixTimestamp64Milli(min(ts)) AS first_seen_ms, \
                toUnixTimestamp64Milli(max(ts)) AS last_seen_ms \
             FROM turmeric.events \
             WHERE project_id = ? AND distinct_id = ? \
             GROUP BY distinct_id LIMIT 1",
        )
        .bind(&project.ch_project_id)
        .bind(distinct_id)
        .fetch_optional()
        .await
        .map_err(|e| map_ch_err("get_person", e))?;
    let Some(r) = row else {
        return Err(Problem::not_found());
    };
    state.revalidate_read(&project, principal, &reader).await?;

    let sessions = query_sessions(
        state,
        principal,
        project_id,
        &SessionsFilter {
            distinct_id: Some(distinct_id.to_owned()),
            since: Some((Utc::now() - Duration::days(30)).to_rfc3339()),
            limit: Some(25),
            ..Default::default()
        },
    )
    .await?;

    let now = Utc::now();
    let person = PersonSummary {
        distinct_id: r.distinct_id,
        properties: serde_json::from_str(&r.props).unwrap_or_else(|_| json!({})),
        event_count: r.event_count,
        session_count: r.session_count,
        first_seen: DateTime::from_timestamp_millis(r.first_seen_ms).unwrap_or(now),
        last_seen: DateTime::from_timestamp_millis(r.last_seen_ms).unwrap_or(now),
    };
    Ok(json!({ "person": person, "sessions": sessions }))
}

async fn get_person(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, String)>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let (project_id, distinct_id) = parse_uuid_str(path)?;
    let payload = query_person(&state, &principal, project_id, &distinct_id).await?;
    Ok(Json(payload))
}

// ============================================================================
// 7. Web Analytics (Traffic, Channels, Pages, Vitals, Bots/AI Agents)
// ============================================================================

#[derive(Debug, Deserialize, Default)]
pub struct WebAnalyticsQuery {
    pub since: Option<String>,
    pub until: Option<String>,
    pub bots: Option<String>,
}

#[derive(Row, Deserialize, Serialize)]
struct RankedBucket {
    key: String,
    count: u64,
    visitors: u64,
}

#[derive(Row, Deserialize)]
struct WebOverviewRow {
    pageviews: u64,
    visitors: u64,
    sessions: u64,
    bounces: u64,
    bot_events: u64,
}

#[derive(Row, Deserialize, Serialize)]
struct VitalSummaryRow {
    name: String,
    p75: f64,
    p95: f64,
    samples: u64,
    poor: u64,
}

pub(crate) async fn query_web_analytics(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    params: &WebAnalyticsQuery,
) -> Result<Value, Problem> {
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;
    let (since, until) = parse_window(params.since.as_deref(), params.until.as_deref(), 24 * 7)?;
    let bot_clause = match params.bots.as_deref().unwrap_or("exclude") {
        "include" => "",
        "only" => {
            " AND (JSONExtractBool(properties, '$bot') = true OR JSONExtractString(properties, '$device_type') = 'bot')"
        }
        _ => {
            " AND NOT (JSONExtractBool(properties, '$bot') = true OR JSONExtractString(properties, '$device_type') = 'bot')"
        }
    };

    let overview: WebOverviewRow = reader
        .client()
        .query(&format!(
            "SELECT \
                toUInt64(countIf(event = '$pageview')) AS pageviews, \
                toUInt64(uniqExact(distinct_id)) AS visitors, \
                toUInt64(uniqExactIf(session_id, session_id != '')) AS sessions, \
                toUInt64(0) AS bounces, \
                toUInt64(countIf(JSONExtractBool(properties, '$bot') = true OR JSONExtractString(properties, '$device_type') = 'bot')) AS bot_events \
             FROM turmeric.events \
             WHERE project_id = ? \
               AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?){bot_clause}"
        ))
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_one()
        .await
        .map_err(|e| map_ch_err("web_overview", e))?;

    let top_pages: Vec<RankedBucket> = reader
        .client()
        .query(&format!(
            "SELECT \
                if(prop_pathname != '', prop_pathname, JSONExtractString(properties, '$pathname')) AS key, \
                count() AS count, \
                uniqExact(distinct_id) AS visitors \
             FROM turmeric.events \
             WHERE project_id = ? AND event = '$pageview' \
               AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?){bot_clause} \
             GROUP BY key HAVING key != '' \
             ORDER BY count DESC LIMIT 20"
        ))
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("web_top_pages", e))?;

    let referrers: Vec<RankedBucket> = reader
        .client()
        .query(&format!(
            "SELECT \
                if(JSONExtractString(properties, '$referring_domain') != '', JSONExtractString(properties, '$referring_domain'), if(domain(JSONExtractString(properties, '$referrer')) != '', domain(JSONExtractString(properties, '$referrer')), 'Direct')) AS key, \
                count() AS count, \
                uniqExact(distinct_id) AS visitors \
             FROM turmeric.events \
             WHERE project_id = ? AND event = '$pageview' \
               AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?){bot_clause} \
             GROUP BY key \
             ORDER BY count DESC LIMIT 15"
        ))
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("web_referrers", e))?;

    let browsers: Vec<RankedBucket> = reader
        .client()
        .query(&format!(
            "SELECT \
                if(JSONExtractString(properties, '$browser') != '', JSONExtractString(properties, '$browser'), 'Unknown') AS key, \
                count() AS count, \
                uniqExact(distinct_id) AS visitors \
             FROM turmeric.events \
             WHERE project_id = ? AND event = '$pageview' \
               AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?){bot_clause} \
             GROUP BY key \
             ORDER BY count DESC LIMIT 10"
        ))
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("web_browsers", e))?;

    let devices: Vec<RankedBucket> = reader
        .client()
        .query(&format!(
            "SELECT \
                if(JSONExtractString(properties, '$device_type') != '', JSONExtractString(properties, '$device_type'), 'Unknown') AS key, \
                count() AS count, \
                uniqExact(distinct_id) AS visitors \
             FROM turmeric.events \
             WHERE project_id = ? AND event = '$pageview' \
               AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?){bot_clause} \
             GROUP BY key \
             ORDER BY count DESC LIMIT 10"
        ))
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("web_devices", e))?;

    let vitals: Vec<VitalSummaryRow> = reader
        .client()
        .query(
            "SELECT \
                name, \
                quantile(0.75)(value) AS p75, \
                quantile(0.95)(value) AS p95, \
                count() AS samples, \
                countIf(rating = 'poor') AS poor \
             FROM turmeric.vitals \
             WHERE project_id = ? \
               AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?) \
             GROUP BY name \
             ORDER BY name ASC",
        )
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("web_vitals", e))?;

    state.revalidate_read(&project, principal, &reader).await?;
    Ok(json!({
        "window": { "since": since, "until": until },
        "overview": {
            "pageviews": overview.pageviews,
            "visitors": overview.visitors,
            "sessions": overview.sessions,
            "bounces": overview.bounces,
            "bot_events": overview.bot_events,
        },
        "top_pages": top_pages,
        "referrers": referrers,
        "browsers": browsers,
        "devices": devices,
        "vitals": vitals,
    }))
}

async fn get_web_analytics(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Query(params): Query<WebAnalyticsQuery>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    Ok(Json(
        query_web_analytics(&state, &principal, project_id, &params).await?,
    ))
}

// ============================================================================
// 8. Heatmaps (Click, Rage-Click, Dead-Click, Scroll Depth)
// ============================================================================

#[derive(Debug, Deserialize, Default)]
pub struct HeatmapQuery {
    pub pathname: Option<String>,
    pub since: Option<String>,
    pub until: Option<String>,
    pub kind: Option<String>,
}

#[derive(Row, Deserialize, Serialize)]
struct ClickHotspotRow {
    selector: String,
    el_text: String,
    event: String,
    clicks: u64,
    sessions: u64,
    avg_x: f64,
    avg_y: f64,
}

#[derive(Row, Deserialize, Serialize)]
struct ScrollBucketRow {
    bucket: u32,
    sessions: u64,
}

fn heatmap_event_clause(kind: Option<&str>) -> &'static str {
    match kind.unwrap_or("all") {
        "rageclick" => " AND event = '$rageclick'",
        "dead_click" => " AND event IN ('$dead_click', '$deadclick')",
        "error_click" => " AND event IN ('$error_click', '$errorclick')",
        "api_error_click" => " AND event = '$api_error_click'",
        "slow_click" => " AND event = '$slow_click'",
        "click" => {
            " AND event = '$autocapture' AND JSONExtractString(properties, '$event_type') IN ('', 'click')"
        }
        _ => {
            " AND ((event = '$autocapture' AND JSONExtractString(properties, '$event_type') IN ('', 'click')) \
              OR event IN ('$rageclick', '$dead_click', '$deadclick', '$error_click', '$errorclick', '$api_error_click', '$slow_click'))"
        }
    }
}

fn heatmap_hotspots_sql(event_clause: &str, path_clause: &str) -> String {
    // SDK click events carry `$elements` (chain of `{tag, id, classes, ...}`)
    // and `$el_name` rather than a flat `$selector`. Prefer explicit `$selector`
    // / `$element_selector` when present, otherwise synthesize a selector from
    // `$elements[1]` (1-indexed in ClickHouse) and fall back to `$el_name`.
    let first_el = "JSONExtractRaw(properties, '$elements', 1)";
    let derived_selector = format!(
        "concat(\
            JSONExtractString({first_el}, 'tag'), \
            if(JSONExtractString({first_el}, 'id') != '', concat('#', JSONExtractString({first_el}, 'id')), ''), \
            if(length(JSONExtract({first_el}, 'classes', 'Array(String)')) > 0, \
               concat('.', arrayStringConcat(arraySlice(JSONExtract({first_el}, 'classes', 'Array(String)'), 1, 3), '.')), \
               '')\
        )"
    );
    format!(
        "SELECT \
            coalesce(\
                nullIf(JSONExtractString(properties, '$selector'), ''), \
                nullIf(JSONExtractString(properties, '$element_selector'), ''), \
                nullIf({derived_selector}, ''), \
                JSONExtractString(properties, '$el_name')\
            ) AS selector, \
            any(coalesce(\
                nullIf(JSONExtractString(properties, '$el_text'), ''), \
                JSONExtractString(properties, '$el_name')\
            )) AS el_text, \
            event, \
            count() AS clicks, \
            uniqExact(session_id) AS sessions, \
            ifNull(avg(JSONExtractFloat(properties, '$x')), 0.0) AS avg_x, \
            ifNull(avg(JSONExtractFloat(properties, '$y')), 0.0) AS avg_y \
         FROM turmeric.events \
         WHERE project_id = ? \
           AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?){event_clause}{path_clause} \
         GROUP BY selector, event \
         HAVING selector != '' \
         ORDER BY clicks DESC LIMIT 100"
    )
}

fn heatmap_scroll_sql(path_clause: &str) -> String {
    // Browser SDK emits `$scroll_depth` (0-100%); keep `$scroll_depth_pct` as fallback.
    format!(
        "SELECT \
            toUInt32(floor(if(JSONHas(properties, '$scroll_depth'), \
                JSONExtractFloat(properties, '$scroll_depth'), \
                JSONExtractFloat(properties, '$scroll_depth_pct')) / 10) * 10) AS bucket, \
            uniqExact(session_id) AS sessions \
         FROM turmeric.events \
         WHERE project_id = ? AND event = '$pageleave' \
           AND (JSONHas(properties, '$scroll_depth') OR JSONHas(properties, '$scroll_depth_pct')) \
           AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?){path_clause} \
         GROUP BY bucket ORDER BY bucket ASC"
    )
}

pub(crate) async fn query_heatmaps(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    params: &HeatmapQuery,
) -> Result<Value, Problem> {
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;
    let (since, until) = parse_window(params.since.as_deref(), params.until.as_deref(), 24 * 7)?;
    let pathname = params.pathname.as_deref().unwrap_or("");
    let path_clause = if pathname.is_empty() {
        ""
    } else {
        " AND (prop_pathname = ? OR JSONExtractString(properties, '$pathname') = ?)"
    };
    let event_clause = heatmap_event_clause(params.kind.as_deref());

    let sql = heatmap_hotspots_sql(event_clause, path_clause);
    let mut q = reader
        .client()
        .query(&sql)
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis());
    if !pathname.is_empty() {
        q = q.bind(pathname).bind(pathname);
    }
    let hotspots: Vec<ClickHotspotRow> = q
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("heatmap_hotspots", e))?;

    let scroll_sql = heatmap_scroll_sql(path_clause);
    let mut sq = reader
        .client()
        .query(&scroll_sql)
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis());
    if !pathname.is_empty() {
        sq = sq.bind(pathname).bind(pathname);
    }
    let scroll_depth: Vec<ScrollBucketRow> = sq
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("heatmap_scroll", e))?;

    state.revalidate_read(&project, principal, &reader).await?;
    Ok(json!({
        "pathname": pathname,
        "window": { "since": since, "until": until },
        "hotspots": hotspots,
        "scroll_depth": scroll_depth,
    }))
}

async fn get_heatmaps(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Query(params): Query<HeatmapQuery>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    Ok(Json(
        query_heatmaps(&state, &principal, project_id, &params).await?,
    ))
}

// ============================================================================
// 9. Ingestion Warnings
// ============================================================================

#[derive(Debug, Deserialize, Default)]
pub struct WarningsQuery {
    pub since: Option<String>,
    pub until: Option<String>,
    pub limit: Option<u64>,
}

#[derive(Row, Deserialize, Serialize)]
struct WarningSummaryRow {
    channel: String,
    reason: String,
    count: u64,
    last_seen_ms: i64,
}

pub(crate) async fn query_warnings(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    params: &WarningsQuery,
) -> Result<Value, Problem> {
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;
    let (since, until) = parse_window(params.since.as_deref(), params.until.as_deref(), 24 * 7)?;
    let limit = params
        .limit
        .unwrap_or(DEFAULT_LIST_LIMIT)
        .clamp(1, MAX_LIST_LIMIT);

    let rows: Vec<WarningSummaryRow> = reader
        .client()
        .query(&format!(
            "SELECT \
                channel, \
                reason, \
                count() AS count, \
                toUnixTimestamp64Milli(max(ts)) AS last_seen_ms \
             FROM turmeric.ingestion_warnings \
             WHERE project_id = ? \
               AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?) \
             GROUP BY channel, reason \
             ORDER BY count DESC, last_seen_ms DESC \
             LIMIT {limit}"
        ))
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("warnings", e))?;
    state.revalidate_read(&project, principal, &reader).await?;
    let warnings: Vec<Value> = rows
        .into_iter()
        .map(|r| {
            json!({
                "channel": r.channel,
                "reason": r.reason,
                "count": r.count,
                "last_seen": DateTime::from_timestamp_millis(r.last_seen_ms),
            })
        })
        .collect();
    Ok(json!({ "warnings": warnings }))
}

async fn list_warnings(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Query(params): Query<WarningsQuery>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    Ok(Json(
        query_warnings(&state, &principal, project_id, &params).await?,
    ))
}

#[derive(Debug, Default, Deserialize)]
pub struct UxDiagnosticsQuery {
    pub since: Option<String>,
    pub until: Option<String>,
    pub first_party_hosts: Option<String>,
    pub limit: Option<u64>,
}

pub(crate) async fn query_ux_diagnostics(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    params: &UxDiagnosticsQuery,
) -> Result<Value, Problem> {
    let (project, reader) = resolve_unrestricted_reader(state, principal, project_id).await?;
    let (since, until) = parse_window(params.since.as_deref(), params.until.as_deref(), 24 * 7)?;
    let limit = params.limit.unwrap_or(500).clamp(10, 2000);

    let event_rows: Vec<EventRow> = reader
        .client()
        .query(&format!(
            "SELECT uuid, event, distinct_id, session_id, toUnixTimestamp64Milli(ts) AS ts_ms,                     properties, release, trace_id, span_id              FROM turmeric.events              WHERE project_id = ?                AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?)              ORDER BY ts DESC              LIMIT {limit}"
        ))
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("ux_events", e))?;

    let net_rows: Vec<NetworkRow> = reader
        .client()
        .query(&format!(
            "SELECT uuid, toUnixTimestamp64Milli(ts) AS ts_ms, method, url, host, path, status,                     initiator, duration, request_headers, response_headers, request_body,                     response_body, trace_id, span_id, error              FROM turmeric.network              WHERE project_id = ?                AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?)              ORDER BY ts DESC              LIMIT {limit}"
        ))
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("ux_network", e))?;

    let err_rows: Vec<ErrorRow> = reader
        .client()
        .query(&format!(
            "SELECT uuid, toUnixTimestamp64Milli(ts) AS ts_ms, kind, level, type, message,                     raw_stack, symbolicated_stack, fingerprint, args, release, url, trace_id              FROM turmeric.errors              WHERE project_id = ?                AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?)              ORDER BY ts DESC              LIMIT {limit}"
        ))
        .bind(&project.ch_project_id)
        .bind(since.timestamp_millis())
        .bind(until.timestamp_millis())
        .fetch_all()
        .await
        .map_err(|e| map_ch_err("ux_errors", e))?;

    state.revalidate_read(&project, principal, &reader).await?;

    let events: Vec<DebugEvent> = event_rows
        .into_iter()
        .map(|r| DebugEvent {
            uuid: r.uuid,
            event: r.event,
            distinct_id: r.distinct_id,
            session_id: r.session_id,
            ts: DateTime::from_timestamp_millis(r.ts_ms).unwrap_or_else(Utc::now),
            properties: serde_json::from_str(&r.properties).unwrap_or_else(|_| json!({})),
            release: r.release,
            trace_id: r.trace_id,
            span_id: r.span_id,
        })
        .collect();
    let network: Vec<DebugNetwork> = net_rows
        .into_iter()
        .map(|r| DebugNetwork {
            uuid: r.uuid,
            ts: DateTime::from_timestamp_millis(r.ts_ms).unwrap_or_else(Utc::now),
            method: r.method,
            url: r.url,
            host: r.host,
            path: r.path,
            status: r.status,
            initiator: r.initiator,
            duration_ms: r.duration,
            request_headers: r.request_headers.into_iter().collect(),
            response_headers: r.response_headers.into_iter().collect(),
            request_body: r.request_body,
            response_body: r.response_body,
            trace_id: r.trace_id,
            span_id: r.span_id,
            error: r.error,
        })
        .collect();
    let errors: Vec<DebugError> = err_rows
        .into_iter()
        .map(|r| DebugError {
            uuid: r.uuid,
            ts: DateTime::from_timestamp_millis(r.ts_ms).unwrap_or_else(Utc::now),
            kind: r.kind,
            level: r.level,
            error_type: r.error_type,
            message: r.message,
            raw_stack: r.raw_stack,
            symbolicated_stack: r.symbolicated_stack,
            fingerprint: r.fingerprint,
            args: r.args,
            release: r.release,
            url: r.url,
            trace_id: r.trace_id,
        })
        .collect();

    let first_party: Vec<String> = params
        .first_party_hosts
        .as_deref()
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();

    let report = turmeric_derive::analyze_ux_diagnostics(&events, &network, &errors, &first_party);
    Ok(serde_json::to_value(&report).unwrap_or_else(|_| json!({})))
}

async fn get_ux_diagnostics(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Query(params): Query<UxDiagnosticsQuery>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    Ok(Json(
        query_ux_diagnostics(&state, &principal, project_id, &params).await?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heatmap_sql_matches_browser_sdk_elements_and_scroll_depth() {
        let all = heatmap_event_clause(None);
        assert!(all.contains("$api_error_click"));
        assert!(all.contains("$dead_click"));
        assert!(all.contains("$slow_click"));
        assert!(all.contains("$event_type"));

        let hotspots = heatmap_hotspots_sql(all, "");
        assert!(hotspots.contains("JSONExtractRaw(properties, '$elements', 1)"));
        assert!(hotspots.contains("JSONExtractString(properties, '$el_name')"));
        assert!(hotspots.contains("JSONExtractString(properties, '$selector')"));

        let scroll = heatmap_scroll_sql("");
        assert!(scroll.contains("JSONHas(properties, '$scroll_depth')"));
        assert!(scroll.contains("JSONExtractFloat(properties, '$scroll_depth')"));
        assert!(scroll.contains("$scroll_depth_pct"));
    }
}
