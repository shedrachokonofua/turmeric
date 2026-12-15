use std::collections::{BTreeMap, BTreeSet};

use axum::{
    Extension, Json,
    extract::{Path, Query, State, rejection::PathRejection},
};
use chrono::{DateTime, Duration, Utc};
use clickhouse::Row;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use turmeric_control::Principal;
use turmeric_derive::{
    DebugTraceSpan, PatternCluster, ReleaseComparison, WindowMetrics, cluster_messages,
    compare_windows,
};
use uuid::Uuid;

use crate::{AppState, Problem};

use super::sessions::fetch_otel_spans_for_verified_traces;
use super::{
    DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT, map_ch_err, parse_uuid, parse_uuid_str, parse_window,
    resolve_unrestricted_reader,
};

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

pub(super) async fn list_errors(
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

pub(super) async fn get_error_detail(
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

pub(super) async fn get_trace(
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

pub(super) async fn list_patterns(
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

pub(super) async fn load_window_metrics(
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

pub(super) async fn compare_releases(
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
