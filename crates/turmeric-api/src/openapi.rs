//! OpenAPI 3.1.0 specification endpoint (`GET /api/v1/openapi.json`) and
//! `spec/openapi.json` drift-check contract (spec §15).

use axum::{Json, http::HeaderValue, response::IntoResponse};
use serde_json::{Map, Value, json};

fn op(tag: &str, summary: &str, status: &str, desc: &str) -> Value {
    json!({
        "tags": [tag],
        "summary": summary,
        "responses": {
            status: { "description": desc },
            "default": {
                "description": "RFC 9457 Problem Details",
                "content": {
                    "application/problem+json": {
                        "schema": { "$ref": "#/components/schemas/Problem" }
                    }
                }
            }
        }
    })
}

fn public_op(tag: &str, summary: &str, status: &str, desc: &str) -> Value {
    let mut v = op(tag, summary, status, desc);
    v["security"] = json!([]);
    v
}

/// Build the canonical OpenAPI 3.1.0 document for Turmeric v1.
pub fn document() -> Value {
    let mut paths = Map::new();

    // System & Auth
    paths.insert(
        "/healthz".into(),
        json!({ "get": public_op("System", "Liveness & readiness check", "200", "Healthy") }),
    );
    paths.insert(
        "/api/v1/openapi.json".into(),
        json!({ "get": public_op("System", "OpenAPI 3.1.0 specification", "200", "OpenAPI JSON") }),
    );
    paths.insert("/api/v1/me".into(), json!({ "get": op("Auth", "Current authenticated principal", "200", "Principal metadata") }));
    paths.insert("/auth/config".into(), json!({ "get": public_op("Auth", "OIDC browser login configuration", "200", "OIDC config") }));
    paths.insert("/auth/login".into(), json!({ "get": public_op("Auth", "Begin OIDC PKCE login redirect", "302", "Redirect to IdP") }));
    paths.insert("/auth/callback".into(), json!({ "get": public_op("Auth", "Complete OIDC callback and set session cookie", "302", "Redirect to /app/") }));
    paths.insert("/auth/logout".into(), json!({ "post": public_op("Auth", "Revoke browser OIDC session cookie", "200", "Logged out") }));
    paths.insert("/api/v1/edge/config".into(), json!({ "get": op("Edge", "Signed Caddy edge module runtime configuration", "200", "Edge config") }));

    // Control plane & IaC
    paths.insert(
        "/api/v1/orgs".into(),
        json!({
            "get": op("Control Plane", "List organizations", "200", "Org list"),
            "post": op("Control Plane", "Create organization", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/orgs/{org}".into(),
        json!({
            "get": op("Control Plane", "Read organization", "200", "Organization"),
            "put": op("Control Plane", "Idempotent upsert organization (IaC)", "200", "Upserted"),
            "patch": op("Control Plane", "Update organization", "200", "Updated")
        }),
    );
    paths.insert(
        "/api/v1/orgs/{org}/members".into(),
        json!({
            "get": op("Control Plane", "List organization members", "200", "Members"),
            "post": op("Control Plane", "Add organization member", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/orgs/{org}/members/{member}".into(),
        json!({
            "get": op("Control Plane", "Read organization member", "200", "Member"),
            "put": op("Control Plane", "Upsert organization member (IaC)", "200", "Upserted"),
            "patch": op("Control Plane", "Update member role", "200", "Updated"),
            "delete": op("Control Plane", "Remove organization member", "204", "Deleted")
        }),
    );
    paths.insert(
        "/api/v1/orgs/{org}/service-accounts".into(),
        json!({
            "get": op("Control Plane", "List service accounts", "200", "Service accounts"),
            "post": op("Control Plane", "Create service account", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/orgs/{org}/service-accounts/{account}".into(),
        json!({
            "get": op("Control Plane", "Read service account", "200", "Service account"),
            "put": op("Control Plane", "Upsert service account (IaC)", "200", "Upserted"),
            "patch": op("Control Plane", "Disable or update service account", "200", "Updated")
        }),
    );
    paths.insert(
        "/api/v1/orgs/{org}/api-tokens".into(),
        json!({
            "get": op("Control Plane", "List API tokens", "200", "API tokens"),
            "post": op("Control Plane", "Create API token", "201", "Created with one-time secret")
        }),
    );
    paths.insert(
        "/api/v1/orgs/{org}/api-tokens/{id}".into(),
        json!({
            "get": op("Control Plane", "Read API token metadata", "200", "Token"),
            "put": op("Control Plane", "Upsert API token (IaC)", "200", "Upserted"),
            "delete": op("Control Plane", "Revoke API token", "204", "Revoked")
        }),
    );
    paths.insert(
        "/api/v1/orgs/{org}/projects".into(),
        json!({
            "get": op("Control Plane", "List org projects", "200", "Projects"),
            "post": op("Control Plane", "Create project", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/orgs/{org}/projects/{project}".into(),
        json!({
            "get": op("Control Plane", "Read project under org", "200", "Project"),
            "put": op("Control Plane", "Upsert project (IaC)", "200", "Upserted")
        }),
    );
    paths.insert(
        "/api/v1/orgs/{org}/audit".into(),
        json!({
            "get": op("Control Plane", "Query OCSF 1.1 audit log", "200", "Audit events")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}".into(),
        json!({
            "get": op("Control Plane", "Read project by UUID", "200", "Project"),
            "patch": op("Control Plane", "Update project settings", "200", "Updated")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/signing-keys".into(),
        json!({
            "get": op("Edge", "List edge HMAC signing keys", "200", "Signing keys")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/signing-keys/{kid}".into(),
        json!({
            "get": op("Edge", "Read edge HMAC signing key metadata", "200", "Signing key"),
            "put": op("Edge", "Upsert edge HMAC signing key (IaC)", "200", "Upserted"),
            "patch": op("Edge", "Update edge HMAC signing key metadata", "200", "Updated")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/signing-keys:rotate".into(),
        json!({
            "post": op("Edge", "Rotate active edge HMAC signing key", "200", "Rotated")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/signing-keys/{kid}/revoke".into(),
        json!({
            "post": op("Edge", "Revoke edge HMAC signing key", "200", "Revoked")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/edge-credentials".into(),
        json!({
            "get": op("Edge", "List edge credentials", "200", "Edge credentials"),
            "post": op("Edge", "Create edge credential", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/edge-credentials/{id}".into(),
        json!({
            "get": op("Edge", "Read edge credential", "200", "Credential"),
            "put": op("Edge", "Upsert edge credential (IaC)", "200", "Upserted"),
            "delete": op("Edge", "Revoke edge credential", "204", "Revoked")
        }),
    );
    paths.insert("/api/v1/projects/{project}/definitions/{kind}".into(), json!({
        "get": op("Definitions", "List declarative project definitions by kind", "200", "Definitions")
    }));
    paths.insert(
        "/api/v1/projects/{project}/definitions/{kind}/{name}".into(),
        json!({
            "get": op("Definitions", "Read declarative definition", "200", "Definition"),
            "put": op("Definitions", "Idempotent upsert definition (IaC)", "200", "Upserted"),
            "delete": op("Definitions", "Delete definition", "204", "Deleted")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/usage".into(),
        json!({
            "get": op("Control Plane", "Project usage & quota meters", "200", "Usage")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/erasures".into(),
        json!({
            "get": op("Compliance", "List GDPR/CCPA erasure jobs", "200", "Erasures"),
            "post": op("Compliance", "Create erasure job", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/erasures/{id}".into(),
        json!({
            "get": op("Compliance", "Read GDPR/CCPA erasure job status", "200", "Erasure job")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/releases/{release}/sourcemaps".into(),
        json!({
            "get": op("Symbolication", "List uploaded sourcemaps for release", "200", "Sourcemaps")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/releases/{release}/sourcemaps/{path}".into(),
        json!({
            "put": op("Symbolication", "Upload sourcemap artifact", "200", "Uploaded"),
            "delete": op("Symbolication", "Delete sourcemap artifact", "204", "Deleted")
        }),
    );

    // Telemetry, Insights & SQL
    paths.insert(
        "/api/v1/events".into(),
        json!({ "get": op("Telemetry", "Stream/paginate raw events", "200", "Events page") }),
    );
    paths.insert(
        "/api/v1/events/counts".into(),
        json!({ "get": op("Telemetry", "Time-bucketed event counts", "200", "Counts") }),
    );
    paths.insert("/api/v1/projects/{project}/queries".into(), json!({
        "post": op("Analytics", "Execute M5 Insight query (Trends, Funnels, Retention, Stickiness, Lifecycle, Paths)", "200", "Query result")
    }));
    paths.insert(
        "/api/v1/projects/{project}/queries/{id}".into(),
        json!({
            "get": op("Analytics", "Poll async M5 Insight query job state and result", "200", "Query job"),
            "delete": op("Analytics", "Cancel a queued or running async query job", "200", "Cancelled")
        }),
    );
    paths.insert("/api/v1/projects/{project}/sql".into(), json!({
        "post": {
            "tags": ["Analytics"],
            "summary": "Execute read-only tenant-isolated ClickHouse SQL",
            "requestBody": { "required": true, "content": { "application/json": { "schema": { "$ref": "#/components/schemas/SqlRequest" } } } },
            "responses": { "200": { "description": "Tabular rows and columns" } }
        }
    }));

    // Debugging, Session Intelligence & Derived UX
    paths.insert("/api/v1/projects/{project}/sessions".into(), json!({ "get": op("Debugging", "List sessions ranked by frustration, notability, errors, and vitals", "200", "Sessions") }));
    paths.insert("/api/v1/projects/{project}/sessions/{session_id}".into(), json!({ "get": op("Debugging", "Full session detail bundle (events, network, errors, vitals, OTel spans)", "200", "Session detail") }));
    paths.insert("/api/v1/projects/{project}/sessions/{session_id}/dossier".into(), json!({ "get": op("Debugging", "Structured + Markdown AI Session Dossier", "200", "Dossier") }));
    paths.insert("/api/v1/projects/{project}/sessions/{session_id}/repro-bundle".into(), json!({ "get": op("Debugging", "Reproducible bug bundle with HAR 1.2, actions, errors, vitals, and traces", "200", "Repro bundle") }));
    paths.insert("/api/v1/projects/{project}/sessions/{session_id}/root-cause".into(), json!({ "get": op("Debugging", "Click-to-root-cause causal chain (click -> network -> OTel span -> error)", "200", "Root cause report") }));
    paths.insert("/api/v1/projects/{project}/sessions/{session_id}/replay".into(), json!({
        "get": op("Debugging", "Stream decrypted rrweb NDJSON session replay", "200", "NDJSON replay stream"),
        "delete": op("Compliance", "Cryptographically shred per-session replay key", "204", "Shredded")
    }));
    paths.insert(
        "/api/v1/projects/{project}/sessions/{session_id}/replay/assets/{hash}".into(),
        json!({
            "get": op("Debugging", "Fetch a content-addressed replay asset referenced by the session", "200", "Asset bytes")
        }),
    );
    paths.insert("/api/v1/projects/{project}/errors".into(), json!({ "get": op("Debugging", "Grouped frontend errors and console failures", "200", "Error groups") }));
    paths.insert("/api/v1/projects/{project}/errors/{fingerprint}".into(), json!({ "get": op("Debugging", "Symbolicated error issue detail & occurrences", "200", "Error issue") }));
    paths.insert("/api/v1/projects/{project}/traces/{trace_id}".into(), json!({ "get": op("Debugging", "Tenant-verified backend OpenTelemetry waterfall from otel.otel_traces", "200", "Trace waterfall") }));
    paths.insert("/api/v1/projects/{project}/patterns".into(), json!({ "get": op("Debugging", "Drain3-clustered error, console, or network patterns", "200", "Pattern clusters") }));
    paths.insert("/api/v1/projects/{project}/releases/compare".into(), json!({ "get": op("Debugging", "Release Guard before/after regression comparison", "200", "Release comparison") }));
    paths.insert("/api/v1/projects/{project}/ux-diagnostics".into(), json!({ "get": op("Debugging", "Derived UX diagnostics: form analytics, third-party script tax, dead elements, hydration mismatches, and Responsive Ergonomics", "200", "UX diagnostics report") }));
    paths.insert("/api/v1/projects/{project}/people".into(), json!({ "get": op("Analytics", "List identified users and activity summaries", "200", "People list") }));
    paths.insert("/api/v1/projects/{project}/people/{distinct_id}".into(), json!({ "get": op("Analytics", "Person profile & session history", "200", "Person profile") }));
    paths.insert("/api/v1/projects/{project}/web-analytics".into(), json!({ "get": op("Analytics", "Web analytics overview, top pages, referrers, and Core Web Vitals P75/P95", "200", "Web analytics") }));
    paths.insert("/api/v1/projects/{project}/heatmaps".into(), json!({ "get": op("Analytics", "Click hotspots and scroll-depth buckets", "200", "Heatmaps") }));
    paths.insert("/api/v1/projects/{project}/warnings".into(), json!({ "get": op("Operations", "Ingestion validation and drop warnings", "200", "Warnings") }));

    // Workspace, Alerts & AI Hub
    paths.insert(
        "/api/v1/projects/{project}/insights".into(),
        json!({
            "get": op("Workspace", "List saved insights", "200", "Insights"),
            "post": op("Workspace", "Save insight", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/insights/{id}".into(),
        json!({
            "get": op("Workspace", "Read saved insight", "200", "Insight"),
            "put": op("Workspace", "Update saved insight", "200", "Updated"),
            "delete": op("Workspace", "Delete saved insight", "204", "Deleted")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/dashboards".into(),
        json!({
            "get": op("Workspace", "List dashboards", "200", "Dashboards"),
            "post": op("Workspace", "Create dashboard", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/dashboards/{id}".into(),
        json!({
            "get": op("Workspace", "Read dashboard", "200", "Dashboard"),
            "put": op("Workspace", "Update dashboard", "200", "Updated"),
            "delete": op("Workspace", "Delete dashboard", "204", "Deleted")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/annotations".into(),
        json!({
            "get": op("Workspace", "List release/incident annotations", "200", "Annotations"),
            "post": op("Workspace", "Create annotation", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/annotations/{id}".into(),
        json!({
            "delete": op("Workspace", "Delete annotation", "204", "Deleted")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/cohorts".into(),
        json!({
            "get": op("Workspace", "List cohorts", "200", "Cohorts"),
            "post": op("Workspace", "Create cohort", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/cohorts/{id}".into(),
        json!({
            "get": op("Workspace", "Read cohort", "200", "Cohort"),
            "put": op("Workspace", "Update cohort", "200", "Updated"),
            "delete": op("Workspace", "Delete cohort", "204", "Deleted")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/alerts".into(),
        json!({
            "get": op("Alerts", "List alerts", "200", "Alerts"),
            "post": op("Alerts", "Create alert", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/alerts/{id}".into(),
        json!({
            "get": op("Alerts", "Read alert", "200", "Alert"),
            "put": op("Alerts", "Update alert", "200", "Updated"),
            "delete": op("Alerts", "Delete alert", "204", "Deleted")
        }),
    );
    paths.insert("/api/v1/projects/{project}/alerts/{id}/simulate".into(), json!({
        "post": op("Alerts", "Simulate alert threshold over historical telemetry", "200", "Simulation result")
    }));
    paths.insert(
        "/api/v1/projects/{project}/alert-events".into(),
        json!({
            "get": op("Alerts", "List recent fired alert events", "200", "Alert events")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/ai/scanners".into(),
        json!({
            "get": op("AI", "List deterministic session scanners", "200", "Scanners"),
            "post": op("AI", "Create deterministic scanner", "201", "Created")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/ai/scanners/{id}".into(),
        json!({
            "get": op("AI", "Read AI scanner", "200", "Scanner"),
            "put": op("AI", "Update AI scanner", "200", "Updated"),
            "delete": op("AI", "Delete AI scanner", "204", "Deleted")
        }),
    );
    paths.insert("/api/v1/projects/{project}/ai/scanners/{id}/run".into(), json!({
        "post": op("AI", "Run AI scanner over recent notable sessions with PII output gate", "200", "Run results")
    }));
    paths.insert(
        "/api/v1/projects/{project}/ai/scanners/results".into(),
        json!({
            "get": op("AI", "List recent AI scanner findings", "200", "Scanner results")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/ai/scanners/results/{id}/rate".into(),
        json!({
            "post": op("AI", "Submit calibration rating for an AI scanner finding", "200", "Rated finding")
        }),
    );
    paths.insert(
        "/api/v1/projects/{project}/ai/watch".into(),
        json!({
            "get": op("AI", "Prioritized 'What to Watch' AI triage feed", "200", "Watch feed")
        }),
    );
    for (suffix, ops) in [
        (
            "findings/{id}",
            json!({"delete":op("AI","Dismiss finding","200","Dismissed")}),
        ),
        (
            "findings",
            json!({"get":op("AI","Findings and runtime capabilities","200","Inbox")}),
        ),
        (
            "investigations/{id}",
            json!({"get":op("AI","Investigation status and citations","200","Report"),"delete":op("AI","Cancel investigation","200","Cancelled")}),
        ),
        (
            "evidence/{session}",
            json!({"get":op("AI","Versioned session evidence","200","EvidenceBundle")}),
        ),
        (
            "otel-export",
            json!({"get":op("AI","Product OTel settings","200","Settings"),"put":op("AI","Configure product OTel export","200","Settings")}),
        ),
    ] {
        paths.insert(format!("/api/v1/projects/{{project}}/{suffix}"), ops);
    }
    paths.insert("/api/v1/projects/{project}/ai/investigate".into(), json!({
        "post": op("AI", "Submit investigation to configured runtime", "200", "Queued investigation")
    }));

    paths
        .get_mut("/api/v1/projects/{project}/otel-export")
        .unwrap()["put"]["requestBody"] = json!({"required":true,"content":{"application/json":{"schema":{"$ref":"#/components/schemas/OtelExport"}}}});
    paths
        .get_mut("/api/v1/projects/{project}/ai/investigate")
        .unwrap()["post"]["responses"]["501"] = json!({"description":"Runtime disabled"});
    paths
        .get_mut("/api/v1/projects/{project}/ai/investigate")
        .unwrap()["post"]["requestBody"] = json!({
        "required":true,"content":{"application/json":{"schema":{
            "type":"object","required":["question"],
            "properties":{"question":{"type":"string","maxLength":4096},"session_id":{"type":"string"},"finding_id":{"type":"string","format":"uuid"},"mode":{"type":"string","enum":["explain","investigate","reproduce"],"default":"investigate"}}
        }}}
    });
    // MCP Server
    paths.insert("/mcp".into(), json!({
        "post": {
            "tags": ["MCP"],
            "summary": "Streamable HTTP MCP JSON-RPC 2.0 server (40 debugging, analytics, AI, and workspace tools)",
            "requestBody": { "required": true, "content": { "application/json": { "schema": { "$ref": "#/components/schemas/McpRequest" } } } },
            "responses": { "200": { "description": "JSON-RPC 2.0 response" } }
        }
    }));

    json!({
           "openapi": "3.1.0",
           "info": {
               "title": "Turmeric API",
               "version": "1.0.0",
               "summary": "Self-hosted product analytics, session intelligence, AI frontend debugging, and IaC control plane.",
               "description": "Turmeric exposes a versioned REST API with RFC 9457 Problem errors, ETag/If-Match optimistic concurrency, managed_by IaC ownership, a tenant-isolated ClickHouse SQL endpoint, and a Streamable HTTP MCP server at POST /mcp."
           },
           "servers": [
               { "url": "/", "description": "Current Turmeric deployment" }
           ],
           "security": [
               { "bearerAuth": [] },
               { "sessionCookie": [] }
           ],
           "components": {
               "securitySchemes": {
                   "bearerAuth": {
                       "type": "http",
                       "scheme": "bearer",
                       "bearerFormat": "Turmeric API token or OIDC/workload JWT"
                   },
                   "sessionCookie": {
                       "type": "apiKey",
                       "in": "cookie",
                       "name": "turmeric_session"
                   }
               },
               "schemas": {
    "ScannerKind":{"type":"string","enum":turmeric_control::workspace::SCANNER_KINDS},
    "ScannerRating":{"type":"string","enum":turmeric_control::workspace::RATINGS},
    "OtelExport":{"type":"object","required":["enabled"],"properties":{"enabled":{"type":"boolean","default":false},"service_name":{"type":"string"},"service_namespace":{"type":"string"},"deployment_environment":{"type":"string"}}},
    "EvidenceBundle":serde_json::from_str::<Value>(&include_str!("../../../spec/evidence-bundle.schema.json").replace("#/$defs/","#/components/schemas/EvidenceBundle/$defs/")).unwrap(),
                   "Problem": {
                       "type": "object",
                       "description": "RFC 9457 Problem Details error response",
                       "required": ["type", "title", "status", "detail"],
                       "properties": {
                           "type": { "type": "string" },
                           "title": { "type": "string" },
                           "status": { "type": "integer" },
                           "detail": { "type": "string" },
                           "instance": { "type": "string" }
                       }
                   },
                   "Project": {
                       "type": "object",
                       "properties": {
                           "id": { "type": "string", "format": "uuid" },
                           "org_id": { "type": "string", "format": "uuid" },
                           "slug": { "type": "string" },
                           "name": { "type": "string" },
                           "ch_project_id": { "type": "string" },
                           "managed_by": { "type": "string" },
                           "etag": { "type": "string" }
                       }
                   },
                   "Definition": {
                       "type": "object",
                       "properties": {
                           "kind": { "type": "string" },
                           "name": { "type": "string" },
                           "spec": { "type": "object" },
                           "managed_by": { "type": "string" },
                           "etag": { "type": "string" }
                       }
                   },
                   "SqlRequest": {
                       "type": "object",
                       "required": ["sql"],
                       "properties": {
                           "sql": { "type": "string" },
                           "max_rows": { "type": "integer", "minimum": 1, "maximum": 10000 }
                       }
                   },
                   "McpRequest": {
                       "type": "object",
                       "required": ["jsonrpc", "method"],
                       "properties": {
                           "jsonrpc": { "type": "string", "const": "2.0" },
                           "id": {},
                           "method": { "type": "string", "enum": ["initialize", "ping", "tools/list", "tools/call"] },
                           "params": { "type": "object" }
                       }
                   }
               }
           },
           "paths": Value::Object(paths)
       })
}

pub async fn spec() -> impl IntoResponse {
    (
        [(
            axum::http::header::CACHE_CONTROL,
            HeaderValue::from_static("public, max-age=300"),
        )],
        Json(document()),
    )
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn openapi_spec_is_current() {
        let mut rendered = serde_json::to_string_pretty(&document()).expect("serialize openapi");
        rendered.push('\n');
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../spec/openapi.json");
        if std::env::var("UPDATE_SPEC").ok().as_deref() == Some("1") {
            std::fs::write(&path, &rendered).expect("write spec/openapi.json");
        }
        let existing = std::fs::read_to_string(&path).expect(
            "spec/openapi.json missing; run `UPDATE_SPEC=1 cargo test -p turmeric-api openapi_spec_is_current`",
        );
        assert_eq!(
            existing, rendered,
            "spec/openapi.json is stale; run `UPDATE_SPEC=1 cargo test -p turmeric-api openapi_spec_is_current`"
        );
    }
}
