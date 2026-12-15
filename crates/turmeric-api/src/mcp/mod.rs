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
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use turmeric_control::{DefinitionKind, Principal};
use uuid::Uuid;

use crate::{AppState, Problem};

mod catalog;
mod dispatch;

use catalog::tool_definitions;
use dispatch::dispatch_tool;

const PROTOCOL_VERSION: &str = "2025-03-26";

pub fn routes() -> Router<AppState> {
    Router::new().route("/mcp", post(handle_rpc))
}

#[derive(Debug, Deserialize)]
struct JsonRpcRequest {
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
    if let Some(version) = req.jsonrpc.as_deref()
        && version != "2.0"
    {
        return err_rpc(id, -32600, "jsonrpc must be \"2.0\"", None);
    }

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
