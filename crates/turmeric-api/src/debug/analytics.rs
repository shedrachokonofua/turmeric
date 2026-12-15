use axum::{
    Extension, Json,
    extract::{Path, Query, State, rejection::PathRejection},
};
use chrono::{DateTime, Duration, Utc};
use clickhouse::Row;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use turmeric_control::Principal;
use turmeric_derive::{DebugError, DebugEvent, DebugNetwork};
use uuid::Uuid;

use crate::{AppState, Problem};

use super::sessions::{ErrorRow, EventRow, NetworkRow, SessionsFilter, query_sessions};
use super::{
    DEFAULT_LIST_LIMIT, MAX_LIST_LIMIT, map_ch_err, parse_uuid, parse_uuid_str, parse_window,
    resolve_unrestricted_reader,
};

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

pub(super) async fn list_people(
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

pub(super) async fn get_person(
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

pub(super) async fn get_web_analytics(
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

pub(super) async fn get_heatmaps(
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

pub(super) async fn list_warnings(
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
            "SELECT interaction_id, uuid, toUnixTimestamp64Milli(ts) AS ts_ms, method, url, host, path, status,                     initiator, duration, request_headers, response_headers, request_body,                     response_body, trace_id, span_id, error              FROM turmeric.network              WHERE project_id = ?                AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?)              ORDER BY ts DESC              LIMIT {limit}"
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
            "SELECT interaction_id, uuid, toUnixTimestamp64Milli(ts) AS ts_ms, kind, level, type, message,                     raw_stack, symbolicated_stack, fingerprint, args, release, url, trace_id              FROM turmeric.errors              WHERE project_id = ?                AND ts >= fromUnixTimestamp64Milli(?) AND ts < fromUnixTimestamp64Milli(?)              ORDER BY ts DESC              LIMIT {limit}"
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
            interaction_id: r.interaction_id,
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
            interaction_id: r.interaction_id,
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

pub(super) async fn get_ux_diagnostics(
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
