use std::collections::BTreeSet;

use axum::{
    Extension, Json,
    extract::{Path, Query, State, rejection::PathRejection},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, Duration, Utc};
use clickhouse::Row;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use turmeric_control::Principal;
use turmeric_derive::{
    DebugError, DebugEvent, DebugNetwork, DebugSessionSummary, DebugTraceSpan, DebugVital,
    ReproBundle, RootCauseReport, SessionBundleInput, SessionDossier, analyze_root_cause,
    build_dossier, build_repro_bundle,
};
use uuid::Uuid;

use crate::{AppState, Problem};

use super::{
    DEFAULT_LIST_LIMIT, IN_PROGRESS_WINDOW_MINS, MAX_LIST_LIMIT, map_ch_err, parse_uuid,
    parse_uuid_str, parse_window, resolve_unrestricted_reader,
};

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

pub(super) async fn list_sessions(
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
pub(super) struct EventRow {
    #[serde(with = "clickhouse::serde::uuid")]
    pub(super) uuid: Uuid,
    pub(super) event: String,
    pub(super) distinct_id: String,
    pub(super) session_id: String,
    pub(super) ts_ms: i64,
    pub(super) properties: String,
    pub(super) release: String,
    pub(super) trace_id: String,
    pub(super) span_id: String,
}

#[derive(Row, Deserialize)]
pub(super) struct NetworkRow {
    pub(super) interaction_id: String,
    #[serde(with = "clickhouse::serde::uuid")]
    pub(super) uuid: Uuid,
    pub(super) ts_ms: i64,
    pub(super) method: String,
    pub(super) url: String,
    pub(super) host: String,
    pub(super) path: String,
    pub(super) status: Option<u16>,
    pub(super) initiator: String,
    pub(super) duration: f64,
    pub(super) request_headers: Vec<(String, String)>,
    pub(super) response_headers: Vec<(String, String)>,
    pub(super) request_body: String,
    pub(super) response_body: String,
    pub(super) trace_id: String,
    pub(super) span_id: String,
    pub(super) error: String,
}

#[derive(Row, Deserialize)]
pub(super) struct ErrorRow {
    pub(super) interaction_id: String,
    #[serde(with = "clickhouse::serde::uuid")]
    pub(super) uuid: Uuid,
    pub(super) ts_ms: i64,
    pub(super) kind: String,
    pub(super) level: String,
    #[serde(rename = "type")]
    pub(super) error_type: String,
    pub(super) message: String,
    pub(super) raw_stack: String,
    pub(super) symbolicated_stack: String,
    pub(super) fingerprint: String,
    pub(super) args: String,
    pub(super) release: String,
    pub(super) url: String,
    pub(super) trace_id: String,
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

pub(super) async fn fetch_otel_spans_for_verified_traces(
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
            "SELECT interaction_id, uuid, toUnixTimestamp64Milli(ts) AS ts_ms, method, url, host, path, status, \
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
            "SELECT interaction_id, uuid, toUnixTimestamp64Milli(ts) AS ts_ms, kind, level, type, message, \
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
                interaction_id: r.interaction_id,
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
                interaction_id: r.interaction_id,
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
pub(super) struct SessionDetailResponse {
    dossier: SessionDossier,
    root_cause: RootCauseReport,
    summary: DebugSessionSummary,
    events: Vec<DebugEvent>,
    network: Vec<DebugNetwork>,
    errors: Vec<DebugError>,
    vitals: Vec<DebugVital>,
    traces: Vec<DebugTraceSpan>,
}

pub(super) async fn get_session(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, String)>, PathRejection>,
) -> Result<Json<SessionDetailResponse>, Problem> {
    let (project_id, session_id) = parse_uuid_str(path)?;
    let bundle = load_session_bundle(&state, &principal, project_id, &session_id).await?;
    Ok(Json(SessionDetailResponse {
        dossier: build_dossier(&bundle),
        root_cause: analyze_root_cause(&bundle),
        summary: bundle.summary,
        events: bundle.events,
        network: bundle.network,
        errors: bundle.errors,
        vitals: bundle.vitals,
        traces: bundle.traces,
    }))
}

#[derive(Debug, Deserialize, Default)]
pub(super) struct DossierQuery {
    format: Option<String>,
}

pub(super) async fn get_session_dossier(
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

pub(super) async fn get_session_repro(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, String)>, PathRejection>,
) -> Result<Json<ReproBundle>, Problem> {
    let (project_id, session_id) = parse_uuid_str(path)?;
    let bundle = load_session_bundle(&state, &principal, project_id, &session_id).await?;
    Ok(Json(build_repro_bundle(&bundle, Utc::now())))
}

pub(super) async fn get_session_root_cause(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, String)>, PathRejection>,
) -> Result<Json<RootCauseReport>, Problem> {
    let (project_id, session_id) = parse_uuid_str(path)?;
    let bundle = load_session_bundle(&state, &principal, project_id, &session_id).await?;
    Ok(Json(analyze_root_cause(&bundle)))
}
