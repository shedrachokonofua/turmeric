//! Streamable HTTP JSON-RPC 2.0 MCP server mounted at `/mcp` (spec §15).
//!
//! Runs behind `require_bearer`, enforcing the authenticated `Principal`'s
//! org/project authorization, roles, scopes, `EffectiveAccess`, and
//! `ReadCapability` on every tool call.
//!
//! Meridian's `meridian-exchange` service account (`principal.catalog_only`)
//! is permitted on `initialize`, `ping`, and `tools/list`, and denied (`403`)
//! on every `tools/call`.

use std::time::Instant;

use axum::{
    Extension, Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use turmeric_control::{DefinitionKind, Principal, Role, Scope};
use turmeric_derive::{analyze_root_cause, build_dossier, build_repro_bundle};
use turmeric_query::{CompileContext, DefinitionInput, compile_resolved};
use uuid::Uuid;

use crate::{
    AppState, Problem, control, debug, definitions, events, replay, sourcemaps, sql, workspace_http,
};

const PROTOCOL_VERSION: &str = "2025-03-26";

pub fn routes() -> Router<AppState> {
    Router::new().route("/mcp", post(handle_rpc))
}

#[derive(Debug, Deserialize)]
struct JsonRpcRequest {
    #[allow(dead_code)]
    jsonrpc: Option<String>,
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

#[derive(Debug, Serialize)]
struct JsonRpcResponse {
    jsonrpc: &'static str,
    id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<JsonRpcError>,
}

#[derive(Debug, Serialize)]
struct JsonRpcError {
    code: i64,
    message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<Value>,
}

fn ok_rpc(id: Value, result: Value) -> Response {
    Json(JsonRpcResponse {
        jsonrpc: "2.0",
        id,
        result: Some(result),
        error: None,
    })
    .into_response()
}

fn err_rpc(id: Value, code: i64, message: impl Into<String>, data: Option<Value>) -> Response {
    Json(JsonRpcResponse {
        jsonrpc: "2.0",
        id,
        result: None,
        error: Some(JsonRpcError {
            code,
            message: message.into(),
            data,
        }),
    })
    .into_response()
}

fn tool_ok(payload: Value) -> Value {
    let text = serde_json::to_string_pretty(&payload).unwrap_or_else(|_| payload.to_string());
    json!({
        "content": [{ "type": "text", "text": text }],
        "structuredContent": payload,
        "isError": false,
    })
}

fn tool_err(message: impl Into<String>) -> Value {
    let msg = message.into();
    json!({
        "content": [{ "type": "text", "text": msg }],
        "isError": true,
    })
}

async fn handle_rpc(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    _headers: HeaderMap,
    Json(req): Json<JsonRpcRequest>,
) -> Response {
    let Some(id) = req.id else {
        // Notification (e.g., `notifications/initialized`)
        return StatusCode::ACCEPTED.into_response();
    };

    match req.method.as_str() {
        "initialize" => ok_rpc(
            id,
            json!({
                "protocolVersion": PROTOCOL_VERSION,
                "capabilities": {
                    "tools": { "listChanged": false },
                },
                "serverInfo": {
                    "name": "turmeric",
                    "version": env!("CARGO_PKG_VERSION"),
                },
                "instructions": "Turmeric self-hosted product analytics, session replay, and frontend debugging server. Start with `list_orgs` or `list_projects` to discover accessible project UUIDs. Use `ai_watch`, `find_sessions`, `session_dossier`, `get_session`, `inspect_replay`, `root_cause`, `repro_bundle`, `list_errors`, `error_issue`, `get_trace`, `patterns`, `ux_diagnostics`, and `compare_windows` for debugging; `web_analytics`, `heatmaps`, `list_people`, `get_person`, `list_events`, `query_insight`, and `raw_sql` for analytics; `ai_investigate`, `list_scanners`, `manage_scanner`, `run_scanner`, `list_workspace_objects`, `save_workspace_object`, `simulate_alert`, `list_definitions`, and `put_definition` for workspace & AI workflows."
            }),
        ),
        "ping" => ok_rpc(id, json!({})),
        "tools/list" => ok_rpc(id, json!({ "tools": tool_definitions() })),
        "tools/call" => {
            if principal.catalog_only {
                return Problem::forbidden().into_response();
            }
            let name = req.params.get("name").and_then(Value::as_str).unwrap_or("");
            let args = req
                .params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if name.is_empty() {
                return err_rpc(id, -32602, "missing tool name", None);
            }
            let started = Instant::now();
            let project_id_log = args
                .get("project_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let outcome = dispatch_tool(&state, &principal, name, args).await;
            let elapsed_ms = started.elapsed().as_millis() as u64;
            let actor_kind = principal.actor.kind();
            let actor_id = principal.actor.id();
            let jwt_subject = principal.jwt_subject.as_deref().unwrap_or("");
            let on_behalf_of = principal.on_behalf_of.as_deref().unwrap_or("");
            let client_id = principal.client_id.as_deref().unwrap_or("");
            match outcome {
                Ok(value) => {
                    tracing::info!(
                        event = "mcp.tool_call",
                        tool = name,
                        project_id = %project_id_log,
                        actor_type = actor_kind,
                        actor_id = %actor_id,
                        jwt_subject = jwt_subject,
                        on_behalf_of = on_behalf_of,
                        client_id = client_id,
                        duration_ms = elapsed_ms,
                        status = "ok",
                        "mcp tool completed"
                    );
                    ok_rpc(id, tool_ok(value))
                }
                Err(problem) => {
                    tracing::warn!(
                        event = "mcp.tool_call",
                        tool = name,
                        project_id = %project_id_log,
                        actor_type = actor_kind,
                        actor_id = %actor_id,
                        jwt_subject = jwt_subject,
                        on_behalf_of = on_behalf_of,
                        client_id = client_id,
                        duration_ms = elapsed_ms,
                        status = problem.status_code().as_u16(),
                        detail = problem.detail(),
                        "mcp tool returned error"
                    );
                    ok_rpc(
                        id,
                        tool_err(format!(
                            "HTTP {}: {}",
                            problem.status_code().as_u16(),
                            problem.detail()
                        )),
                    )
                }
            }
        }
        _ => err_rpc(
            id,
            -32601,
            format!("method not found: {}", req.method),
            None,
        ),
    }
}

fn require_uuid(args: &Value, key: &str) -> Result<Uuid, Problem> {
    let raw = args
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| Problem::bad_request(format!("{key} (UUID) is required")))?;
    Uuid::parse_str(raw).map_err(|_| Problem::bad_request(format!("{key} must be a valid UUID")))
}

fn require_project_id(args: &Value) -> Result<Uuid, Problem> {
    require_uuid(args, "project_id")
}

fn opt_str(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn require_str(args: &Value, key: &str) -> Result<String, Problem> {
    opt_str(args, key).ok_or_else(|| Problem::bad_request(format!("{key} is required")))
}

fn opt_uuid(args: &Value, key: &str) -> Result<Option<Uuid>, Problem> {
    match opt_str(args, key) {
        None => Ok(None),
        Some(raw) => Uuid::parse_str(&raw)
            .map(Some)
            .map_err(|_| Problem::bad_request(format!("{key} must be a valid UUID"))),
    }
}

fn opt_datetime(args: &Value, key: &str) -> Result<Option<DateTime<Utc>>, Problem> {
    match opt_str(args, key) {
        None => Ok(None),
        Some(raw) => DateTime::parse_from_rfc3339(&raw)
            .map(|dt| Some(dt.with_timezone(&Utc)))
            .map_err(|_| Problem::bad_request(format!("{key} must be RFC 3339"))),
    }
}

fn parse_definition_kind(raw: &str) -> Result<DefinitionKind, Problem> {
    match raw {
        "virtual-events" | "virtual_events" => Ok(DefinitionKind::VirtualEvents),
        "property-rules" | "property_rules" => Ok(DefinitionKind::PropertyRules),
        "lookup-tables" | "lookup_tables" => Ok(DefinitionKind::LookupTables),
        "endpoint-patterns" | "endpoint_patterns" => Ok(DefinitionKind::EndpointPatterns),
        other => Err(Problem::bad_request(format!(
            "kind must be one of virtual-events, property-rules, lookup-tables, endpoint-patterns (got {other:?})"
        ))),
    }
}

async fn dispatch_tool(
    state: &AppState,
    principal: &Principal,
    name: &str,
    args: Value,
) -> Result<Value, Problem> {
    match name {
        // =====================================================================
        // 1. Multi-Org Discovery, Config & Ops Health
        // =====================================================================
        "list_orgs" => {
            let orgs = state.control.list_orgs(principal).await?;
            let items: Vec<Value> = orgs
                .into_iter()
                .map(|o| {
                    json!({
                        "id": o.id,
                        "slug": o.slug,
                        "name": o.name,
                        "created_at": o.created_at,
                    })
                })
                .collect();
            Ok(json!({ "orgs": items }))
        }

        "list_projects" => {
            let org_filter = opt_str(&args, "org");
            let pairs = state
                .control
                .list_accessible_projects(principal, org_filter.as_deref())
                .await?;
            let items: Vec<Value> = pairs
                .into_iter()
                .map(|(p, org)| {
                    json!({
                        "id": p.id,
                        "org_id": p.org_id,
                        "org_slug": org.slug,
                        "org_name": org.name,
                        "slug": p.slug,
                        "name": p.name,
                        "ch_project_id": p.ch_project_id,
                        "created_at": p.created_at,
                    })
                })
                .collect();
            Ok(json!({ "projects": items }))
        }

        "get_project" => {
            let project_id = require_project_id(&args)?;
            state
                .control
                .resolve_project(project_id, principal, Role::Viewer, Scope::ProjectsRead)
                .await?;
            let details = state.control.read_project(project_id).await?;
            Ok(control::project_document(&details))
        }

        "project_usage" => {
            let project_id = require_project_id(&args)?;
            let today = Utc::now().date_naive();
            let from = opt_str(&args, "from")
                .unwrap_or_else(|| (today - Duration::days(14)).format("%Y-%m-%d").to_string());
            let to = opt_str(&args, "to")
                .unwrap_or_else(|| (today + Duration::days(1)).format("%Y-%m-%d").to_string());
            control::query_project_usage(state, principal, project_id, &from, &to).await
        }

        "list_warnings" => {
            let project_id = require_project_id(&args)?;
            let params = debug::WarningsQuery {
                since: opt_str(&args, "since"),
                until: opt_str(&args, "until"),
                limit: args.get("limit").and_then(Value::as_u64),
            };
            debug::query_warnings(state, principal, project_id, &params).await
        }

        "list_sourcemaps" => {
            let project_id = require_project_id(&args)?;
            let release = require_str(&args, "release")?;
            let limit = args.get("limit").and_then(Value::as_u64).map(|v| v as u32);
            let cursor = opt_str(&args, "cursor");
            sourcemaps::query_sourcemaps(
                state,
                principal,
                project_id,
                &release,
                limit,
                cursor.as_deref(),
            )
            .await
        }

        "list_audit" => {
            let org_ref = require_str(&args, "org")?;
            let project = opt_uuid(&args, "project_id")?;
            let since = opt_datetime(&args, "since")?;
            let until = opt_datetime(&args, "until")?;
            let limit = args.get("limit").and_then(Value::as_u64).unwrap_or(100) as usize;
            control::query_audit(state, principal, &org_ref, project, since, until, limit).await
        }

        // =====================================================================
        // 2. Session Intelligence, Replay & Frontend Debugging
        // =====================================================================
        "find_sessions" => {
            let project_id = require_project_id(&args)?;
            let filter = debug::SessionsFilter {
                since: opt_str(&args, "since"),
                until: opt_str(&args, "until"),
                distinct_id: opt_str(&args, "distinct_id"),
                min_frustration: args.get("min_frustration").and_then(Value::as_u64),
                min_notability: args.get("min_notability").and_then(Value::as_u64),
                has_errors: args.get("has_errors").and_then(Value::as_bool),
                has_replay: args.get("has_replay").and_then(Value::as_bool),
                in_progress: args.get("in_progress").and_then(Value::as_bool),
                url_contains: opt_str(&args, "url_contains"),
                limit: args.get("limit").and_then(Value::as_u64).or(Some(25)),
                offset: args.get("offset").and_then(Value::as_u64),
            };
            let sessions = debug::query_sessions(state, principal, project_id, &filter).await?;
            Ok(json!({ "sessions": sessions }))
        }

        "get_session" => {
            let project_id = require_project_id(&args)?;
            let session_id = require_str(&args, "session_id")?;
            let include_network_bodies = args
                .get("include_network_bodies")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let max_events = args
                .get("max_events")
                .and_then(Value::as_u64)
                .unwrap_or(200)
                .clamp(1, 1000) as usize;
            let mut bundle =
                debug::load_session_bundle(state, principal, project_id, &session_id).await?;
            let total_events = bundle.events.len();
            if bundle.events.len() > max_events {
                bundle.events.truncate(max_events);
            }
            if !include_network_bodies {
                for net in &mut bundle.network {
                    net.request_body.clear();
                    net.response_body.clear();
                }
            }
            Ok(json!({
                "summary": bundle.summary,
                "events": bundle.events,
                "network": bundle.network,
                "errors": bundle.errors,
                "vitals": bundle.vitals,
                "traces": bundle.traces,
                "events_truncated": total_events > max_events,
                "total_events": total_events,
            }))
        }

        "session_dossier" => {
            let project_id = require_project_id(&args)?;
            let session_id = require_str(&args, "session_id")?;
            let bundle =
                debug::load_session_bundle(state, principal, project_id, &session_id).await?;
            let dossier = build_dossier(&bundle);
            Ok(serde_json::to_value(&dossier).unwrap_or_else(|_| json!({})))
        }

        "inspect_replay" => {
            let project_id = require_project_id(&args)?;
            let session_id = require_str(&args, "session_id")?;
            let params = replay::ReplayInspectParams {
                mode: opt_str(&args, "mode"),
                chunk_seq: args.get("chunk_seq").and_then(Value::as_u64),
                since_ms: args.get("since_ms").and_then(Value::as_i64),
                until_ms: args.get("until_ms").and_then(Value::as_i64),
                max_chunks: args
                    .get("max_chunks")
                    .and_then(Value::as_u64)
                    .map(|v| v as usize),
                max_items: args
                    .get("max_items")
                    .and_then(Value::as_u64)
                    .map(|v| v as usize),
                max_bytes: args
                    .get("max_bytes")
                    .and_then(Value::as_u64)
                    .map(|v| v as usize),
            };
            replay::inspect_session_replay(state, principal, project_id, &session_id, &params).await
        }

        "list_errors" => {
            let project_id = require_project_id(&args)?;
            let filter = debug::ErrorsFilter {
                since: opt_str(&args, "since"),
                until: opt_str(&args, "until"),
                release: opt_str(&args, "release"),
                kind: opt_str(&args, "kind"),
                level: opt_str(&args, "level"),
                search: opt_str(&args, "search"),
                limit: args.get("limit").and_then(Value::as_u64).or(Some(25)),
            };
            let errors = debug::query_errors(state, principal, project_id, &filter).await?;
            Ok(json!({ "errors": errors }))
        }

        "error_issue" => {
            let project_id = require_project_id(&args)?;
            let fingerprint = require_str(&args, "fingerprint")?;
            let detail =
                debug::query_error_detail(state, principal, project_id, &fingerprint).await?;
            Ok(serde_json::to_value(&detail).unwrap_or_else(|_| json!({})))
        }

        "root_cause" => {
            let project_id = require_project_id(&args)?;
            let session_id = require_str(&args, "session_id")?;
            let bundle =
                debug::load_session_bundle(state, principal, project_id, &session_id).await?;
            let report = analyze_root_cause(&bundle);
            Ok(serde_json::to_value(&report).unwrap_or_else(|_| json!({})))
        }

        "repro_bundle" => {
            let project_id = require_project_id(&args)?;
            let session_id = require_str(&args, "session_id")?;
            let bundle =
                debug::load_session_bundle(state, principal, project_id, &session_id).await?;
            let repro = build_repro_bundle(&bundle, Utc::now());
            Ok(serde_json::to_value(&repro).unwrap_or_else(|_| json!({})))
        }

        "get_trace" => {
            let project_id = require_project_id(&args)?;
            let trace_id = require_str(&args, "trace_id")?;
            let trace = debug::query_trace(state, principal, project_id, &trace_id).await?;
            Ok(serde_json::to_value(&trace).unwrap_or_else(|_| json!({})))
        }

        "patterns" => {
            let project_id = require_project_id(&args)?;
            let query = debug::PatternsQuery {
                source: opt_str(&args, "source"),
                since: opt_str(&args, "since"),
                until: opt_str(&args, "until"),
                limit: args
                    .get("limit")
                    .and_then(Value::as_u64)
                    .map(|v| v as usize),
            };
            let patterns = debug::query_patterns(state, principal, project_id, &query).await?;
            Ok(json!({ "patterns": patterns }))
        }

        "ux_diagnostics" => {
            let project_id = require_project_id(&args)?;
            let params = debug::UxDiagnosticsQuery {
                since: opt_str(&args, "since"),
                until: opt_str(&args, "until"),
                first_party_hosts: opt_str(&args, "first_party_hosts"),
                limit: args.get("limit").and_then(Value::as_u64),
            };
            debug::query_ux_diagnostics(state, principal, project_id, &params).await
        }

        "compare_windows" => {
            let project_id = require_project_id(&args)?;
            let query = debug::ReleaseCompareQuery {
                baseline_release: opt_str(&args, "baseline_release"),
                candidate_release: opt_str(&args, "candidate_release"),
                baseline_since: opt_str(&args, "baseline_since"),
                baseline_until: opt_str(&args, "baseline_until"),
                candidate_since: opt_str(&args, "candidate_since"),
                candidate_until: opt_str(&args, "candidate_until"),
            };
            let cmp = debug::query_release_compare(state, principal, project_id, &query).await?;
            Ok(serde_json::to_value(&cmp).unwrap_or_else(|_| json!({})))
        }

        // =====================================================================
        // 3. Product & Web Analytics, People, Heatmaps & Events
        // =====================================================================
        "web_analytics" => {
            let project_id = require_project_id(&args)?;
            let params = debug::WebAnalyticsQuery {
                since: opt_str(&args, "since"),
                until: opt_str(&args, "until"),
                bots: opt_str(&args, "bots"),
            };
            debug::query_web_analytics(state, principal, project_id, &params).await
        }

        "heatmaps" => {
            let project_id = require_project_id(&args)?;
            let params = debug::HeatmapQuery {
                pathname: opt_str(&args, "pathname"),
                since: opt_str(&args, "since"),
                until: opt_str(&args, "until"),
                kind: opt_str(&args, "kind"),
            };
            debug::query_heatmaps(state, principal, project_id, &params).await
        }

        "list_people" => {
            let project_id = require_project_id(&args)?;
            let params = debug::PeopleQuery {
                search: opt_str(&args, "search"),
                limit: args.get("limit").and_then(Value::as_u64).or(Some(25)),
                offset: args.get("offset").and_then(Value::as_u64),
            };
            let people = debug::query_people(state, principal, project_id, &params).await?;
            Ok(json!({ "people": people }))
        }

        "get_person" => {
            let project_id = require_project_id(&args)?;
            let distinct_id = require_str(&args, "distinct_id")?;
            debug::query_person(state, principal, project_id, &distinct_id).await
        }

        "list_events" => {
            let project_id = require_project_id(&args)?;
            let params = events::EventsFilter {
                event: opt_str(&args, "event"),
                session_id: opt_str(&args, "session_id"),
                distinct_id: opt_str(&args, "distinct_id"),
                since: opt_str(&args, "since"),
                until: opt_str(&args, "until"),
                limit: args.get("limit").and_then(Value::as_u64).map(|v| v as u32),
                cursor: opt_str(&args, "cursor"),
            };
            let page = events::query_events(state, principal, project_id, &params).await?;
            Ok(serde_json::to_value(&page).unwrap_or_else(|_| json!({})))
        }

        "query_insight" => {
            let project_id = require_project_id(&args)?;
            let insight_val = args
                .get("insight")
                .ok_or_else(|| Problem::bad_request("insight object is required"))?;
            let insight_bytes = serde_json::to_vec(insight_val)
                .map_err(|_| Problem::bad_request("invalid insight JSON"))?;
            let insight = turmeric_query::parse(&insight_bytes)
                .map_err(|e| Problem::bad_request(e.to_string()))?;

            let project = state
                .control
                .resolve_project(project_id, principal, Role::Viewer, Scope::QueryRead)
                .await?;
            let settings = state.control.settings(project.id).await?;
            let reader = state.read_capability(&project, principal).await?;
            let context = CompileContext {
                project_id: &project.ch_project_id,
                timezone: &settings.timezone,
                now: Utc::now(),
                test_account_filters: &settings.test_account_filters,
            };
            let compiled = compile_resolved(&reader, &insight, context)
                .await
                .map_err(|e| Problem::bad_request(e.to_string()))?;
            let measured = compiled
                .execute_measured(&reader, None, None, None, None)
                .await
                .map_err(|e| {
                    tracing::error!(error = %e, "mcp query_insight execution failed");
                    Problem::internal()
                })?;
            state.revalidate_read(&project, principal, &reader).await?;
            Ok(json!({
                "result": measured.result,
                "read_rows": measured.read_rows,
            }))
        }

        "raw_sql" => {
            let project_id = require_project_id(&args)?;
            let query = require_str(&args, "sql")?;
            sql::execute_sql_json(state, principal, project_id, &query).await
        }

        "describe_schema" => Ok(json!({
            "tables": {
                "turmeric.events": {
                    "description": "Product, navigation ($pageview, $pageleave), autocapture ($autocapture), and frustration ($rageclick, $dead_click, $slow_click, $error_click, $api_error_click) events",
                    "columns": ["project_id", "uuid", "event", "distinct_id", "session_id", "ts", "properties", "person_properties", "release", "trace_id", "span_id", "prop_current_url", "prop_pathname", "prop_host", "prop_browser", "prop_os", "prop_device_type"]
                },
                "turmeric.sessions": {
                    "description": "AggregatingMergeTree session summaries (use *Merge combinators: argMaxMerge(distinct_id), minMerge(`start`), maxMerge(`end`), countMerge(event_count), sumMerge(error_count), sumMerge(network_error_count), sumMerge(frustration_weight), maxMerge(worst_lcp), sumMerge(replay_chunks))",
                    "columns": ["project_id", "session_id", "distinct_id", "start", "end", "event_count", "pageview_count", "error_count", "console_error_count", "network_count", "network_error_count", "frustration_weight", "rageclick_count", "dead_click_count", "worst_lcp", "worst_inp", "worst_cls", "replay_chunks", "entry_url", "exit_url"]
                },
                "turmeric.network": {
                    "description": "Captured browser fetch/XHR requests with timing, status, headers, redacted bodies, and W3C trace_id/span_id",
                    "columns": ["project_id", "uuid", "session_id", "distinct_id", "ts", "method", "url", "host", "path", "status", "initiator", "duration", "request_headers", "response_headers", "request_body", "response_body", "trace_id", "span_id", "error"]
                },
                "turmeric.errors": {
                    "description": "Captured browser exceptions, unhandled rejections, and console entries with fingerprints and symbolicated stack traces",
                    "columns": ["project_id", "uuid", "session_id", "distinct_id", "ts", "kind", "level", "type", "message", "raw_stack", "symbolicated_stack", "fingerprint", "release", "url", "trace_id", "count"]
                },
                "turmeric.vitals": {
                    "description": "Core Web Vitals (lcp, inp, cls, fcp, ttfb) and Long Animation Frame (LoAF) attribution",
                    "columns": ["project_id", "uuid", "session_id", "distinct_id", "ts", "name", "value", "rating", "navigation_type", "attribution", "loaf_scripts", "url", "release"]
                },
                "turmeric.replay_index": {
                    "description": "Encrypted rrweb session replay chunks stored in S3/SeaweedFS (use `inspect_replay` to decrypt and summarize safely)",
                    "columns": ["project_id", "session_id", "seq", "first_ts", "last_ts", "bytes", "raw_bytes"]
                },
                "turmeric.ingestion_warnings": {
                    "description": "Validation/ingestion warnings emitted when payloads are truncated or rejected",
                    "columns": ["project_id", "ts", "channel", "reason", "batch_id"]
                }
            },
            "insight_examples": {
                "trends": {
                    "kind": "Trends",
                    "version": 1,
                    "range": { "last": "7d" },
                    "interval": "day",
                    "series": [{ "event": "$pageview", "math": "total" }]
                },
                "funnels": {
                    "kind": "Funnels",
                    "version": 1,
                    "range": { "last": "14d" },
                    "window": "30m",
                    "steps": [{ "event": "$pageview" }, { "event": "$autocapture" }]
                },
                "retention": {
                    "kind": "Retention",
                    "version": 1,
                    "range": { "last": "14d" },
                    "period": "day",
                    "periods": 7,
                    "cohort_event": { "event": "$pageview" },
                    "return_event": { "event": "$pageview" }
                }
            },
            "note": "Row policies enforce tenant isolation automatically for every project reader (`turmeric_ro`). Use `get_trace` to fetch joined backend OpenTelemetry spans from `otel.otel_traces`."
        })),

        // =====================================================================
        // 4. AI Layer: Watch Feed, Investigator & Scanners/Scouts
        // =====================================================================
        "ai_watch" => {
            let project_id = require_project_id(&args)?;
            workspace_http::build_ai_watch_feed(state, principal, project_id).await
        }

        "ai_investigate" => {
            let project_id = require_project_id(&args)?;
            let question = require_str(&args, "question")?;
            let session_id = opt_str(&args, "session_id");
            workspace_http::run_ai_investigate(
                state,
                principal,
                project_id,
                &question,
                session_id.as_deref(),
            )
            .await
        }

        "list_scanners" => {
            let project_id = require_project_id(&args)?;
            let project = state
                .control
                .resolve_project(project_id, principal, Role::Viewer, Scope::EventsRead)
                .await?;
            let scanners = state.control.list_scanners(project.id).await?;
            let include_results = args
                .get("include_results")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            let limit = args
                .get("limit")
                .and_then(Value::as_i64)
                .unwrap_or(50)
                .clamp(1, 200);
            if include_results {
                let results = state
                    .control
                    .list_scanner_results(project.id, limit)
                    .await?;
                Ok(json!({ "scanners": scanners, "results": results }))
            } else {
                Ok(json!({ "scanners": scanners }))
            }
        }

        "manage_scanner" => {
            let project_id = require_project_id(&args)?;
            let project = state
                .control
                .resolve_project(project_id, principal, Role::Member, Scope::QueryWrite)
                .await?;
            let action = require_str(&args, "action")?;
            match action.as_str() {
                "create" => {
                    let name = require_str(&args, "name")?;
                    let kind = opt_str(&args, "kind").unwrap_or_else(|| "frustration".to_owned());
                    let prompt = opt_str(&args, "prompt").unwrap_or_default();
                    let executor =
                        opt_str(&args, "executor").unwrap_or_else(|| "direct".to_owned());
                    let model = opt_str(&args, "model").unwrap_or_default();
                    let enabled = args.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                    let sample_rate = args
                        .get("sample_rate")
                        .and_then(Value::as_f64)
                        .unwrap_or(1.0);
                    let max_budget_cents = args
                        .get("max_budget_cents")
                        .and_then(Value::as_i64)
                        .unwrap_or(500) as i32;
                    let created = state
                        .control
                        .create_scanner(
                            project.id,
                            &name,
                            &kind,
                            &prompt,
                            &executor,
                            &model,
                            enabled,
                            sample_rate,
                            max_budget_cents,
                        )
                        .await?;
                    Ok(json!({ "scanner": created }))
                }
                "delete" => {
                    let scanner_id = require_uuid(&args, "scanner_id")?;
                    state.control.delete_scanner(project.id, scanner_id).await?;
                    Ok(json!({ "deleted": true, "scanner_id": scanner_id }))
                }
                "rate_result" => {
                    let result_id = require_uuid(&args, "result_id")?;
                    let rating = require_str(&args, "rating")?;
                    let updated = state
                        .control
                        .rate_scanner_result(project.id, result_id, &rating)
                        .await?;
                    Ok(json!({ "result": updated }))
                }
                other => Err(Problem::bad_request(format!(
                    "action must be create, delete, or rate_result (got {other:?})"
                ))),
            }
        }

        "run_scanner" => {
            let project_id = require_project_id(&args)?;
            let scanner_id = require_uuid(&args, "scanner_id")?;
            let session_id = opt_str(&args, "session_id");
            let limit = args.get("limit").and_then(Value::as_u64);
            workspace_http::execute_scanner(
                state,
                principal,
                project_id,
                scanner_id,
                session_id.as_deref(),
                limit,
            )
            .await
        }

        // =====================================================================
        // 5. Workspace Objects & Retroactive Definitions
        // =====================================================================
        "list_workspace_objects" => {
            let project_id = require_project_id(&args)?;
            let project = state
                .control
                .resolve_project(project_id, principal, Role::Viewer, Scope::QueryRead)
                .await?;
            let kind = opt_str(&args, "kind").unwrap_or_else(|| "all".to_owned());
            let mut out = serde_json::Map::new();
            let want = |k: &str| kind == "all" || kind == k;
            if want("insights") {
                out.insert(
                    "insights".to_owned(),
                    json!(state.control.list_saved_insights(project.id).await?),
                );
            }
            if want("dashboards") {
                out.insert(
                    "dashboards".to_owned(),
                    json!(state.control.list_dashboards(project.id).await?),
                );
            }
            if want("annotations") {
                out.insert(
                    "annotations".to_owned(),
                    json!(state.control.list_annotations(project.id).await?),
                );
            }
            if want("cohorts") {
                out.insert(
                    "cohorts".to_owned(),
                    json!(state.control.list_cohorts(project.id).await?),
                );
            }
            if want("alerts") {
                out.insert(
                    "alerts".to_owned(),
                    json!(state.control.list_alerts(project.id).await?),
                );
            }
            if want("alert_events") {
                out.insert(
                    "alert_events".to_owned(),
                    json!(state.control.list_alert_events(project.id).await?),
                );
            }
            if out.is_empty() {
                return Err(Problem::bad_request(format!(
                    "kind must be one of all, insights, dashboards, annotations, cohorts, alerts, alert_events (got {kind:?})"
                )));
            }
            Ok(Value::Object(out))
        }

        "save_workspace_object" => {
            let project_id = require_project_id(&args)?;
            let project = state
                .control
                .resolve_project(project_id, principal, Role::Member, Scope::QueryWrite)
                .await?;
            let kind = require_str(&args, "kind")?;
            let delete = args.get("delete").and_then(Value::as_bool).unwrap_or(false);
            let id = opt_uuid(&args, "id")?;
            let actor = workspace_http::actor_label_for_org(principal, project.org_id);

            match kind.as_str() {
                "insight" | "insights" => {
                    if delete {
                        let target =
                            id.ok_or_else(|| Problem::bad_request("id is required to delete"))?;
                        state
                            .control
                            .delete_saved_insight(project.id, target)
                            .await?;
                        return Ok(json!({ "deleted": true, "kind": "insight", "id": target }));
                    }
                    let name = require_str(&args, "name")?;
                    let description = opt_str(&args, "description").unwrap_or_default();
                    let insight_kind =
                        opt_str(&args, "insight_kind").unwrap_or_else(|| "Trends".to_owned());
                    let query = args.get("query").cloned().ok_or_else(|| {
                        Problem::bad_request("query object is required for insight")
                    })?;
                    if let Some(target) = id {
                        let updated = state
                            .control
                            .update_saved_insight(
                                project.id,
                                target,
                                &name,
                                &description,
                                &insight_kind,
                                query,
                            )
                            .await?;
                        Ok(json!({ "insight": updated }))
                    } else {
                        let created = state
                            .control
                            .create_saved_insight(
                                project.id,
                                &name,
                                &description,
                                &insight_kind,
                                query,
                                &actor,
                            )
                            .await?;
                        Ok(json!({ "insight": created }))
                    }
                }
                "dashboard" | "dashboards" => {
                    if delete {
                        let target =
                            id.ok_or_else(|| Problem::bad_request("id is required to delete"))?;
                        state.control.delete_dashboard(project.id, target).await?;
                        return Ok(json!({ "deleted": true, "kind": "dashboard", "id": target }));
                    }
                    let name = require_str(&args, "name")?;
                    let description = opt_str(&args, "description").unwrap_or_default();
                    let layout = args.get("layout").cloned().unwrap_or_else(|| json!([]));
                    if let Some(target) = id {
                        let updated = state
                            .control
                            .update_dashboard(project.id, target, &name, &description, layout)
                            .await?;
                        Ok(json!({ "dashboard": updated }))
                    } else {
                        let created = state
                            .control
                            .create_dashboard(project.id, &name, &description, layout, &actor)
                            .await?;
                        Ok(json!({ "dashboard": created }))
                    }
                }
                "annotation" | "annotations" => {
                    if delete {
                        let target =
                            id.ok_or_else(|| Problem::bad_request("id is required to delete"))?;
                        state.control.delete_annotation(project.id, target).await?;
                        return Ok(json!({ "deleted": true, "kind": "annotation", "id": target }));
                    }
                    let title = opt_str(&args, "title")
                        .or_else(|| opt_str(&args, "name"))
                        .ok_or_else(|| Problem::bad_request("title is required for annotation"))?;
                    let body = opt_str(&args, "body")
                        .or_else(|| opt_str(&args, "description"))
                        .unwrap_or_default();
                    let ann_kind =
                        opt_str(&args, "annotation_kind").unwrap_or_else(|| "manual".to_owned());
                    let dashboard_id = opt_uuid(&args, "dashboard_id")?;
                    let ts = opt_datetime(&args, "ts")?.unwrap_or_else(Utc::now);
                    let created = state
                        .control
                        .create_annotation(
                            project.id,
                            dashboard_id,
                            ts,
                            &title,
                            &body,
                            &ann_kind,
                            &actor,
                        )
                        .await?;
                    Ok(json!({ "annotation": created }))
                }
                "cohort" | "cohorts" => {
                    if delete {
                        let target =
                            id.ok_or_else(|| Problem::bad_request("id is required to delete"))?;
                        state.control.delete_cohort(project.id, target).await?;
                        return Ok(json!({ "deleted": true, "kind": "cohort", "id": target }));
                    }
                    let name = require_str(&args, "name")?;
                    let description = opt_str(&args, "description").unwrap_or_default();
                    let definition = args.get("definition").cloned().ok_or_else(|| {
                        Problem::bad_request("definition object is required for cohort")
                    })?;
                    let created = state
                        .control
                        .create_cohort(project.id, &name, &description, definition, &actor)
                        .await?;
                    Ok(json!({ "cohort": created }))
                }
                "alert" | "alerts" => {
                    if delete {
                        let target =
                            id.ok_or_else(|| Problem::bad_request("id is required to delete"))?;
                        state.control.delete_alert(project.id, target).await?;
                        return Ok(json!({ "deleted": true, "kind": "alert", "id": target }));
                    }
                    let name = require_str(&args, "name")?;
                    let alert_kind =
                        opt_str(&args, "alert_kind").unwrap_or_else(|| "error_spike".to_owned());
                    let config = args
                        .get("config")
                        .cloned()
                        .unwrap_or_else(|| json!({ "threshold": 5 }));
                    let webhook_url = opt_str(&args, "webhook_url").unwrap_or_default();
                    let enabled = args.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                    if let Some(target) = id {
                        let updated = state
                            .control
                            .update_alert(project.id, target, &name, config, &webhook_url, enabled)
                            .await?;
                        Ok(json!({ "alert": updated }))
                    } else {
                        let created = state
                            .control
                            .create_alert(
                                project.id,
                                &name,
                                &alert_kind,
                                config,
                                &webhook_url,
                                enabled,
                            )
                            .await?;
                        Ok(json!({ "alert": created }))
                    }
                }
                other => Err(Problem::bad_request(format!(
                    "kind must be insight, dashboard, annotation, cohort, or alert (got {other:?})"
                ))),
            }
        }

        "simulate_alert" => {
            let project_id = require_project_id(&args)?;
            let alert_id = require_uuid(&args, "alert_id")?;
            workspace_http::run_simulate_alert(state, principal, project_id, alert_id).await
        }

        "list_definitions" => {
            let project_id = require_project_id(&args)?;
            state
                .control
                .resolve_project(project_id, principal, Role::Viewer, Scope::DefinitionRead)
                .await?;
            if let Some(kind_str) = opt_str(&args, "kind") {
                let kind = parse_definition_kind(&kind_str)?;
                let defs = state.control.list_definitions(project_id, kind).await?;
                Ok(json!({ "kind": kind.as_str(), "definitions": defs }))
            } else {
                let virtual_events = state
                    .control
                    .list_definitions(project_id, DefinitionKind::VirtualEvents)
                    .await?;
                let property_rules = state
                    .control
                    .list_definitions(project_id, DefinitionKind::PropertyRules)
                    .await?;
                let lookup_tables = state
                    .control
                    .list_definitions(project_id, DefinitionKind::LookupTables)
                    .await?;
                let endpoint_patterns = state
                    .control
                    .list_definitions(project_id, DefinitionKind::EndpointPatterns)
                    .await?;
                Ok(json!({
                    "virtual-events": virtual_events,
                    "property-rules": property_rules,
                    "lookup-tables": lookup_tables,
                    "endpoint-patterns": endpoint_patterns,
                }))
            }
        }

        "put_definition" => {
            let project_id = require_project_id(&args)?;
            let kind = parse_definition_kind(&require_str(&args, "kind")?)?;
            let def_name = require_str(&args, "name")?;
            let dry_run = args
                .get("dry_run")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let if_match = opt_str(&args, "if_match");
            let doc = args.get("input").cloned().ok_or_else(|| {
                Problem::bad_request("input object (DefinitionInput) is required")
            })?;
            let input: DefinitionInput = serde_json::from_value(doc)
                .map_err(|e| Problem::bad_request(format!("invalid definition input: {e}")))?;
            definitions::put_definition_mcp(
                state,
                principal,
                definitions::PutDefinitionMcp {
                    project_id,
                    kind,
                    name: def_name,
                    input,
                    if_match,
                    dry_run,
                },
            )
            .await
        }

        other => Err(Problem::bad_request(format!("unknown tool: {other}"))),
    }
}

fn read_only_annotations() -> Value {
    json!({
        "readOnlyHint": true,
        "destructiveHint": false,
        "idempotentHint": true,
    })
}

fn write_annotations(destructive: bool, idempotent: bool) -> Value {
    json!({
        "readOnlyHint": false,
        "destructiveHint": destructive,
        "idempotentHint": idempotent,
    })
}

fn tool_definitions() -> Vec<Value> {
    let ro = read_only_annotations();
    let wr_create = write_annotations(false, false);
    let wr_mut = write_annotations(true, false);
    let wr_idem = write_annotations(false, true);

    vec![
        // --- 1. Discovery, Config & Ops Health ---
        json!({
            "name": "list_orgs",
            "description": "List all Turmeric organizations accessible to the current caller.",
            "annotations": ro,
            "inputSchema": { "type": "object", "properties": {}, "additionalProperties": false }
        }),
        json!({
            "name": "list_projects",
            "description": "List all Turmeric projects accessible across all your organizations, including UUIDs, org slugs, and project slugs.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "properties": {
                    "org": { "type": "string", "description": "Optional org slug or UUID filter" }
                },
                "additionalProperties": false
            }
        }),
        json!({
            "name": "get_project",
            "description": "Read a project's configuration: allowed origins, retention, timezone, consent mode, remote SDK config, quotas, and test-account filters.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" }
                }
            }
        }),
        json!({
            "name": "project_usage",
            "description": "Read daily metered ingestion volume (events, network, errors, console, vitals, replay bytes, sessions) for a project.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "from": { "type": "string", "description": "Start UTC date YYYY-MM-DD (default 14 days ago)" },
                    "to": { "type": "string", "description": "Exclusive end UTC date YYYY-MM-DD (default tomorrow)" }
                }
            }
        }),
        json!({
            "name": "list_warnings",
            "description": "List recent ingestion, truncation, or quota warnings for a project.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "since": { "type": "string", "description": "RFC 3339 start timestamp" },
                    "until": { "type": "string", "description": "RFC 3339 end timestamp" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 500 }
                }
            }
        }),
        json!({
            "name": "list_sourcemaps",
            "description": "List uploaded JavaScript sourcemaps for a project release to verify stack-trace symbolication coverage.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "release"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "release": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 1000 },
                    "cursor": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "list_audit",
            "description": "Read the organization's control-plane audit trail (requires org Admin role + audit:read scope).",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["org"],
                "properties": {
                    "org": { "type": "string", "description": "Organization slug or UUID" },
                    "project_id": { "type": "string", "format": "uuid" },
                    "since": { "type": "string", "description": "RFC 3339 start timestamp" },
                    "until": { "type": "string", "description": "RFC 3339 end timestamp" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 500 }
                }
            }
        }),
        // --- 2. Session Intelligence, Replay & Frontend Debugging ---
        json!({
            "name": "find_sessions",
            "description": "Find captured user sessions filtered by frustration score, notability, errors, replay availability, URL substring, distinct_id, time window, or in-progress status.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "since": { "type": "string", "description": "RFC 3339 start timestamp (default 7d ago)" },
                    "until": { "type": "string", "description": "RFC 3339 end timestamp (default now)" },
                    "distinct_id": { "type": "string" },
                    "min_frustration": { "type": "integer", "minimum": 0, "maximum": 100 },
                    "min_notability": { "type": "integer", "minimum": 0, "maximum": 100 },
                    "has_errors": { "type": "boolean" },
                    "has_replay": { "type": "boolean" },
                    "in_progress": { "type": "boolean" },
                    "url_contains": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200 },
                    "offset": { "type": "integer", "minimum": 0 }
                }
            }
        }),
        json!({
            "name": "get_session",
            "description": "Fetch the full raw session bundle (events, network requests, errors, Web Vitals, joined OTel spans) with optional network body inclusion and event truncation cap.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "session_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "session_id": { "type": "string" },
                    "include_network_bodies": { "type": "boolean", "description": "Include redacted request/response bodies (default false)" },
                    "max_events": { "type": "integer", "minimum": 1, "maximum": 1000, "description": "Max events to return (default 200)" }
                }
            }
        }),
        json!({
            "name": "session_dossier",
            "description": "Build a compact chronological AI debugging dossier for a session: summary, key frustration/error moments, events, failed network calls, symbolicated errors, Web Vitals, joined backend OTel trace spans, and Markdown report.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "session_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "session_id": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "inspect_replay",
            "description": "Decrypt and inspect a session's rrweb replay chunks safely with PII scrubbing and size caps. Supports mode='summary' (URLs, viewport, gaps, interaction counts), 'timeline' (clicks/inputs/scrolls/DOM text with resolved selectors), or 'dom_snapshot' (semantic outline of visible UI elements).",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "session_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "session_id": { "type": "string" },
                    "mode": { "type": "string", "enum": ["summary", "timeline", "dom_snapshot"], "description": "Inspection view (default summary)" },
                    "chunk_seq": { "type": "integer", "minimum": 0, "description": "Optional specific replay chunk sequence number" },
                    "since_ms": { "type": "integer", "description": "Optional start epoch timestamp in ms (timeline mode)" },
                    "until_ms": { "type": "integer", "description": "Optional end epoch timestamp in ms (timeline mode)" },
                    "max_chunks": { "type": "integer", "minimum": 1, "maximum": 24, "description": "Max chunks to decrypt (default 8)" },
                    "max_items": { "type": "integer", "minimum": 1, "maximum": 300, "description": "Max timeline items (default 100)" },
                    "max_bytes": { "type": "integer", "minimum": 1024, "maximum": 131072, "description": "Response payload cap in bytes (default 32768)" }
                }
            }
        }),
        json!({
            "name": "list_errors",
            "description": "List fingerprinted frontend errors and console errors ranked by volume and sessions affected.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "since": { "type": "string" },
                    "until": { "type": "string" },
                    "release": { "type": "string" },
                    "kind": { "type": "string", "description": "exception, unhandledrejection, or console" },
                    "level": { "type": "string", "description": "error, warn, etc." },
                    "search": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200 }
                }
            }
        }),
        json!({
            "name": "error_issue",
            "description": "Inspect a single fingerprinted error issue with symbolicated/raw stack traces, affected releases, and recent occurrences with session_id and trace_id links.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "fingerprint"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "fingerprint": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "root_cause",
            "description": "Run click-to-root-cause correlation on a session: links frustrated clicks ($rageclick, $dead_click, $error_click, $api_error_click) to failing network calls, JS exceptions, and backend OTel error spans.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "session_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "session_id": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "repro_bundle",
            "description": "Export a structured bug reproduction bundle for a session including HAR 1.2 network log, ordered user actions, errors, Web Vitals, joined OTel traces, and replay URL.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "session_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "session_id": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "get_trace",
            "description": "Fetch tenant-verified backend OpenTelemetry trace spans (`otel.otel_traces`) linked to a frontend trace_id.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "trace_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "trace_id": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "patterns",
            "description": "Cluster error messages, console logs, or failed network requests into Drain3 templates ranked by count and affected sessions.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "source": { "type": "string", "enum": ["errors", "console", "network"] },
                    "since": { "type": "string" },
                    "until": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100 }
                }
            }
        }),
        json!({
            "name": "ux_diagnostics",
            "description": "Analyze form abandonment, third-party script/API latency tax, dead/frustrating UI elements, React/Svelte SSR hydration mismatches, and Responsive Ergonomics issues (horizontal overflow, sticky/fixed chrome crowding, small/crowded tap targets, pinch-to-zoom, input auto-zoom, and virtual keyboard occlusion).",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "since": { "type": "string" },
                    "until": { "type": "string" },
                    "first_party_hosts": { "type": "string", "description": "Comma-separated first-party domains" },
                    "limit": { "type": "integer", "minimum": 10, "maximum": 2000 }
                }
            }
        }),
        json!({
            "name": "compare_windows",
            "description": "Compare crash-free rate, error rate, frustration, Web Vitals P75, and new/spiking error fingerprints between two releases or time windows (Release Guard).",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "baseline_release": { "type": "string" },
                    "candidate_release": { "type": "string" },
                    "baseline_since": { "type": "string" },
                    "baseline_until": { "type": "string" },
                    "candidate_since": { "type": "string" },
                    "candidate_until": { "type": "string" }
                }
            }
        }),
        // --- 3. Product & Web Analytics, People, Heatmaps & Events ---
        json!({
            "name": "web_analytics",
            "description": "Web analytics overview: pageviews, unique visitors, sessions, bounce rate, bot/AI-agent traffic breakdown, top pages, referrers, browsers, OS, devices, and P75/P95 Core Web Vitals.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "since": { "type": "string", "description": "RFC 3339 start timestamp (default 7d ago)" },
                    "until": { "type": "string", "description": "RFC 3339 end timestamp (default now)" },
                    "bots": { "type": "string", "enum": ["exclude", "include", "only"], "description": "Bot/AI-agent traffic filter" }
                }
            }
        }),
        json!({
            "name": "heatmaps",
            "description": "Click, rage-click, dead-click, slow-click, and error-click hotspots grouped by CSS selector plus scroll-depth buckets.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "pathname": { "type": "string", "description": "Optional URL pathname filter" },
                    "since": { "type": "string" },
                    "until": { "type": "string" },
                    "kind": { "type": "string", "description": "Optional click kind filter (e.g. click, rageclick, dead_click)" }
                }
            }
        }),
        json!({
            "name": "list_people",
            "description": "Search users/people in a project by distinct_id or person properties.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "search": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200 },
                    "offset": { "type": "integer", "minimum": 0 }
                }
            }
        }),
        json!({
            "name": "get_person",
            "description": "Inspect one person's merged properties, first/last seen timestamps, event/session counts, and recent 30-day sessions.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "distinct_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "distinct_id": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "list_events",
            "description": "Search raw captured events with cursor pagination, filtered by event name, session_id, distinct_id, and time window.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "event": { "type": "string" },
                    "session_id": { "type": "string" },
                    "distinct_id": { "type": "string" },
                    "since": { "type": "string" },
                    "until": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 1000 },
                    "cursor": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "query_insight",
            "description": "Run a structured Turmeric M5 insight query (Trends, Funnels, Retention, Stickiness, Lifecycle, or Paths) against the project.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "insight"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "insight": { "type": "object", "description": "Valid Turmeric v1 Insight JSON document (call describe_schema for examples)" }
                }
            }
        }),
        json!({
            "name": "raw_sql",
            "description": "Run a read-only ClickHouse SQL query against the project's tenant-isolated reader (`turmeric_ro`).",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "sql"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "sql": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "describe_schema",
            "description": "Describe Turmeric's ClickHouse tables, columns, aggregation combinators, and example Insight JSON documents.",
            "annotations": ro,
            "inputSchema": { "type": "object", "properties": {}, "additionalProperties": false }
        }),
        // --- 4. AI Layer: Watch Feed, Investigator & Scanners/Scouts ---
        json!({
            "name": "ai_watch",
            "description": "Prioritized 'What to watch' feed combining notable frustrated sessions, top errors, and recent AI scanner findings.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" }
                }
            }
        }),
        json!({
            "name": "ai_investigate",
            "description": "Run an evidence-grounded telemetry investigation answering a natural-language question over recent errors, sessions, and an optional specific session_id, returning citations.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "question"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "question": { "type": "string" },
                    "session_id": { "type": "string", "description": "Optional session_id to focus on" }
                }
            }
        }),
        json!({
            "name": "list_scanners",
            "description": "List configured AI session scanners/scouts for a project and optionally their recent findings.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "include_results": { "type": "boolean", "description": "Include recent findings (default true)" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200 }
                }
            }
        }),
        json!({
            "name": "manage_scanner",
            "description": "Create or delete an AI scanner/scout, or rate a scanner finding (requires Member role + query:write scope).",
            "annotations": wr_mut,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "action"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "action": { "type": "string", "enum": ["create", "delete", "rate_result"] },
                    "name": { "type": "string", "description": "Scanner name (for create)" },
                    "kind": { "type": "string", "description": "Scanner kind, e.g. frustration, errors, ux (for create)" },
                    "prompt": { "type": "string", "description": "Custom scanner instructions (for create)" },
                    "executor": { "type": "string", "description": "direct (default)" },
                    "model": { "type": "string", "description": "Optional model override" },
                    "enabled": { "type": "boolean" },
                    "sample_rate": { "type": "number", "minimum": 0, "maximum": 1 },
                    "max_budget_cents": { "type": "integer", "minimum": 0 },
                    "scanner_id": { "type": "string", "format": "uuid", "description": "Required for delete" },
                    "result_id": { "type": "string", "format": "uuid", "description": "Required for rate_result" },
                    "rating": { "type": "string", "description": "useful, noisy, or dismissed (for rate_result)" }
                }
            }
        }),
        json!({
            "name": "run_scanner",
            "description": "Execute an AI scanner against a specific session_id or the top recent sessions, honoring budget caps and PII scrubbing (requires Member role + query:write scope).",
            "annotations": wr_create,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "scanner_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "scanner_id": { "type": "string", "format": "uuid" },
                    "session_id": { "type": "string", "description": "Optional specific session to scan" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 20, "description": "Number of recent sessions when session_id is omitted (default 5)" }
                }
            }
        }),
        // --- 5. Workspace Objects & Retroactive Definitions ---
        json!({
            "name": "list_workspace_objects",
            "description": "List saved workspace objects in a project: insights, dashboards, annotations, cohorts, alerts, and alert_events.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "kind": {
                        "type": "string",
                        "enum": ["all", "insights", "dashboards", "annotations", "cohorts", "alerts", "alert_events"],
                        "description": "Which object collection to return (default all)"
                    }
                }
            }
        }),
        json!({
            "name": "save_workspace_object",
            "description": "Create, update, or delete a saved insight, dashboard, deploy/incident annotation, cohort, or alert rule (requires Member role + query:write scope).",
            "annotations": wr_mut,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "kind"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "kind": { "type": "string", "enum": ["insight", "dashboard", "annotation", "cohort", "alert"] },
                    "id": { "type": "string", "format": "uuid", "description": "Existing object UUID for update or delete" },
                    "delete": { "type": "boolean", "description": "Set true with id to delete the object" },
                    "name": { "type": "string" },
                    "title": { "type": "string", "description": "Title for annotation" },
                    "description": { "type": "string" },
                    "body": { "type": "string", "description": "Body for annotation" },
                    "insight_kind": { "type": "string", "description": "Trends, Funnels, Retention, etc." },
                    "query": { "type": "object", "description": "Insight query JSON (for insight)" },
                    "layout": { "type": "array", "description": "Dashboard layout array (for dashboard)" },
                    "dashboard_id": { "type": "string", "format": "uuid", "description": "Optional dashboard link for annotation" },
                    "annotation_kind": { "type": "string", "description": "manual, deploy, incident (for annotation)" },
                    "ts": { "type": "string", "description": "RFC 3339 timestamp for annotation" },
                    "definition": { "type": "object", "description": "Cohort definition JSON (for cohort)" },
                    "alert_kind": { "type": "string", "description": "error_spike, frustration_spike, release_regression (for alert)" },
                    "config": { "type": "object", "description": "Alert threshold/window config JSON (for alert)" },
                    "webhook_url": { "type": "string" },
                    "enabled": { "type": "boolean" }
                }
            }
        }),
        json!({
            "name": "simulate_alert",
            "description": "Dry-run an alert rule against the last 7 days of telemetry, returning observed metric vs threshold and whether it would fire.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "alert_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "alert_id": { "type": "string", "format": "uuid" }
                }
            }
        }),
        json!({
            "name": "list_definitions",
            "description": "List retroactive query-time definitions (virtual-events, property-rules, lookup-tables, endpoint-patterns) for a project.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "kind": {
                        "type": "string",
                        "enum": ["virtual-events", "property-rules", "lookup-tables", "endpoint-patterns"],
                        "description": "Optional kind filter (omit to list all four)"
                    }
                }
            }
        }),
        json!({
            "name": "put_definition",
            "description": "Validate or upsert a retroactive definition (virtual-events, property-rules, lookup-tables, endpoint-patterns). Supports dry_run=true to validate without writing (requires Member role + definition:write scope).",
            "annotations": wr_idem,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "kind", "name", "input"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "kind": { "type": "string", "enum": ["virtual-events", "property-rules", "lookup-tables", "endpoint-patterns"] },
                    "name": { "type": "string", "description": "Definition natural key name" },
                    "input": { "type": "object", "description": "DefinitionInput JSON ({definition, rows?, managed_by?})" },
                    "if_match": { "type": "string", "description": "ETag required when updating an existing definition" },
                    "dry_run": { "type": "boolean", "description": "Validate without saving (default false)" }
                }
            }
        }),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_catalog_has_37_unique_annotated_tools() {
        let defs = tool_definitions();
        assert_eq!(defs.len(), 37);
        let mut names = std::collections::HashSet::new();
        for def in &defs {
            let name = def["name"].as_str().expect("tool name");
            assert!(names.insert(name), "duplicate tool name {name}");
            assert!(
                def["description"].as_str().is_some_and(|s| !s.is_empty()),
                "empty description for {name}"
            );
            assert!(
                def["annotations"].is_object(),
                "missing annotations for {name}"
            );
            assert_eq!(
                def["inputSchema"]["type"], "object",
                "bad schema for {name}"
            );
        }
    }
}
