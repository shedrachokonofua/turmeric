//! Streamable HTTP JSON-RPC 2.0 MCP server mounted at `/mcp` (spec §15).
//!
//! Runs behind `require_bearer`, enforcing the authenticated `Principal`'s
//! org/project authorization, scopes, `EffectiveAccess`, and `ReadCapability`
//! on every tool call. Exposes 13 curated tools for AI frontend debugging:
//! - `list_projects`
//! - `find_sessions`
//! - `session_dossier`
//! - `list_errors`
//! - `error_issue`
//! - `root_cause`
//! - `repro_bundle`
//! - `get_trace`
//! - `query_insight`
//! - `raw_sql`
//! - `describe_schema`
//! - `patterns`
//! - `compare_windows`

use std::time::Instant;

use axum::{
    Extension, Json, Router,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::post,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use turmeric_control::{Principal, Role, Scope};
use turmeric_derive::{analyze_root_cause, build_dossier, build_repro_bundle};
use turmeric_query::{CompileContext, compile_resolved};
use uuid::Uuid;

use crate::{AppState, Problem, debug, sql};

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
                "instructions": "Turmeric self-hosted product analytics & frontend debugging server. Start with `list_projects` to discover project UUIDs, then use `find_sessions`, `session_dossier`, `root_cause`, `repro_bundle`, `list_errors`, `error_issue`, `get_trace`, `patterns`, `compare_windows`, `query_insight`, or `raw_sql`."
            }),
        ),
        "ping" => ok_rpc(id, json!({})),
        "tools/list" => ok_rpc(id, json!({ "tools": tool_definitions() })),
        "tools/call" => {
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
            let outcome = dispatch_tool(&state, &principal, name, args).await;
            let elapsed_ms = started.elapsed().as_millis() as u64;
            match outcome {
                Ok(value) => {
                    tracing::info!(
                        event = "mcp.tool_call",
                        tool = name,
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

fn require_project_id(args: &Value) -> Result<Uuid, Problem> {
    let raw = args
        .get("project_id")
        .and_then(Value::as_str)
        .ok_or_else(|| Problem::bad_request("project_id (UUID) is required"))?;
    Uuid::parse_str(raw).map_err(|_| Problem::bad_request("project_id must be a valid UUID"))
}

fn opt_str(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

async fn dispatch_tool(
    state: &AppState,
    principal: &Principal,
    name: &str,
    args: Value,
) -> Result<Value, Problem> {
    match name {
        "list_projects" => {
            let projects = state
                .control
                .list_projects(principal.org, principal)
                .await?;
            let items: Vec<Value> = projects
                .into_iter()
                .map(|p| {
                    json!({
                        "id": p.id,
                        "org_id": p.org_id,
                        "slug": p.slug,
                        "name": p.name,
                        "ch_project_id": p.ch_project_id,
                        "created_at": p.created_at,
                    })
                })
                .collect();
            Ok(json!({ "projects": items }))
        }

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

        "session_dossier" => {
            let project_id = require_project_id(&args)?;
            let session_id = opt_str(&args, "session_id")
                .ok_or_else(|| Problem::bad_request("session_id is required"))?;
            let bundle =
                debug::load_session_bundle(state, principal, project_id, &session_id).await?;
            let dossier = build_dossier(&bundle);
            Ok(serde_json::to_value(&dossier).unwrap_or_else(|_| json!({})))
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
            let fingerprint = opt_str(&args, "fingerprint")
                .ok_or_else(|| Problem::bad_request("fingerprint is required"))?;
            let detail =
                debug::query_error_detail(state, principal, project_id, &fingerprint).await?;
            Ok(serde_json::to_value(&detail).unwrap_or_else(|_| json!({})))
        }

        "root_cause" => {
            let project_id = require_project_id(&args)?;
            let session_id = opt_str(&args, "session_id")
                .ok_or_else(|| Problem::bad_request("session_id is required"))?;
            let bundle =
                debug::load_session_bundle(state, principal, project_id, &session_id).await?;
            let report = analyze_root_cause(&bundle);
            Ok(serde_json::to_value(&report).unwrap_or_else(|_| json!({})))
        }

        "repro_bundle" => {
            let project_id = require_project_id(&args)?;
            let session_id = opt_str(&args, "session_id")
                .ok_or_else(|| Problem::bad_request("session_id is required"))?;
            let bundle =
                debug::load_session_bundle(state, principal, project_id, &session_id).await?;
            let repro = build_repro_bundle(&bundle, Utc::now());
            Ok(serde_json::to_value(&repro).unwrap_or_else(|_| json!({})))
        }

        "get_trace" => {
            let project_id = require_project_id(&args)?;
            let trace_id = opt_str(&args, "trace_id")
                .ok_or_else(|| Problem::bad_request("trace_id is required"))?;
            let trace = debug::query_trace(state, principal, project_id, &trace_id).await?;
            Ok(serde_json::to_value(&trace).unwrap_or_else(|_| json!({})))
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
            let query = opt_str(&args, "sql")
                .ok_or_else(|| Problem::bad_request("sql string is required"))?;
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
                    "description": "Encrypted rrweb session replay chunks stored in S3/SeaweedFS",
                    "columns": ["project_id", "session_id", "seq", "first_ts", "last_ts", "bytes", "raw_bytes"]
                },
                "turmeric.ingestion_warnings": {
                    "description": "Validation/ingestion warnings emitted when payloads are truncated or rejected",
                    "columns": ["project_id", "ts", "channel", "reason", "batch_id"]
                }
            },
            "note": "Row policies enforce tenant isolation automatically for every project reader (`turmeric_ro`). Use `get_trace` to fetch joined backend OpenTelemetry spans from `otel.otel_traces`."
        })),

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

        other => Err(Problem::bad_request(format!("unknown tool: {other}"))),
    }
}

fn tool_definitions() -> Vec<Value> {
    vec![
        json!({
            "name": "list_projects",
            "description": "List all Turmeric projects accessible to the current API token, including UUIDs and slugs.",
            "inputSchema": { "type": "object", "properties": {}, "additionalProperties": false }
        }),
        json!({
            "name": "find_sessions",
            "description": "Find captured user sessions filtered by frustration score, notability, errors, replay availability, URL substring, distinct_id, time window, or in-progress status.",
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
                    "limit": { "type": "integer", "minimum": 1, "maximum": 200 }
                }
            }
        }),
        json!({
            "name": "session_dossier",
            "description": "Build a compact chronological AI debugging dossier for a session: summary, key frustration/error moments, events, failed network calls, symbolicated errors, Web Vitals, joined backend OTel trace spans, and Markdown report.",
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
            "name": "list_errors",
            "description": "List fingerprinted frontend errors and console errors ranked by volume and sessions affected.",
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
            "name": "query_insight",
            "description": "Run a structured Turmeric M5 insight query (Trends, Funnels, Retention, Stickiness, Lifecycle, or Paths) against the project.",
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "insight"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "insight": { "type": "object", "description": "Valid Turmeric v1 Insight JSON document" }
                }
            }
        }),
        json!({
            "name": "raw_sql",
            "description": "Run a read-only ClickHouse SQL query against the project's tenant-isolated reader (`turmeric_ro`).",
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
            "description": "Describe Turmeric's ClickHouse tables, columns, and aggregation combinators.",
            "inputSchema": { "type": "object", "properties": {}, "additionalProperties": false }
        }),
        json!({
            "name": "patterns",
            "description": "Cluster error messages, console logs, or failed network requests into Drain3 templates ranked by count and affected sessions.",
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
            "description": "Analyze form abandonment, third-party script/API latency tax, dead/frustrating UI elements, and React/Svelte SSR hydration mismatches.",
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
    ]
}
