use serde_json::{Value, json};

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

pub(super) fn tool_definitions() -> Vec<Value> {
    let ro = read_only_annotations();
    let wr_create = write_annotations(false, false);
    let wr_mut = write_annotations(true, false);
    let wr_idem = write_annotations(false, true);

    let mut tools = vec![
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
            "name": "diff_dom",
            "description": "List observed DOM mutations (added/removed nodes, text changes, attribute changes) between two epoch millisecond timestamps with PII masking.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "session_id", "since_ms", "until_ms"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "session_id": { "type": "string" },
                    "since_ms": { "type": "integer" },
                    "until_ms": { "type": "integer" }
                }
            }
        }),
        json!({
            "name": "inspect_interaction",
            "description": "Inspect all events, network requests, and frontend errors sharing a single $interaction_id within a session.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "session_id", "interaction_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "session_id": { "type": "string" },
                    "interaction_id": { "type": "string" }
                }
            }
        }),
        json!({
            "name": "get_evidence",
            "description": "Fetch a session's portable EvidenceBundle (with provenance links and coverage flags) or dereference a specific observation by UUID.",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "session_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "session_id": { "type": "string" },
                    "uuid": { "type": "string" },
                    "investigation_id": { "type": "string", "format": "uuid" }
                }
            }
        }),
        json!({
            "name": "inspect_replay",
            "description": "Decrypt and inspect a session's rrweb replay chunks safely with PII scrubbing and size caps. Supports mode='summary' (URLs, viewport, gaps, interaction counts), 'timeline' (clicks/inputs/scrolls/DOM text with resolved selectors), or 'dom_snapshot' (semantic outline or point-in-time HTML reconstruction at at_ms with node_id/selector/search_text zoom).",
            "annotations": ro,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "session_id"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "session_id": { "type": "string" },
                    "mode": { "type": "string", "enum": ["summary", "timeline", "dom_snapshot"], "description": "Inspection view (default summary)" },
                    "at_ms": { "type": "integer", "description": "Target epoch timestamp in ms for point-in-time DOM reconstruction" },
                    "node_id": { "type": "integer", "description": "Target rrweb DOM node ID to zoom around" },
                    "selector": { "type": "string", "description": "Simple CSS selector: tag, #id, .class, tag#id, tag.class, [attr], or [attr=\"val\"]" },
                    "search_text": { "type": "string", "description": "Case-insensitive visible text substring to locate in the reconstructed DOM" },
                    "ancestor_levels": { "type": "integer", "description": "Parent levels to include above a matched DOM node" },
                    "max_depth": { "type": "integer", "description": "Max subtree depth to render in compact HTML" },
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
            "description": "Submit a durable investigation to the configured agent runtime. Returns a run ID.",
            "annotations": wr_create,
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
            "description": "List configured deterministic session scanners for a project and optionally their recent findings.",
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
            "description": "Create or delete a deterministic scanner, or rate a scanner finding (requires Member role + query:write scope).",
            "annotations": wr_mut,
            "inputSchema": {
                "type": "object",
                "required": ["project_id", "action"],
                "properties": {
                    "project_id": { "type": "string", "format": "uuid" },
                    "action": { "type": "string", "enum": ["create", "delete", "rate_result"] },
                    "name": { "type": "string", "description": "Scanner name (for create)" },
                    "kind": { "type": "string", "enum": turmeric_control::workspace::SCANNER_KINDS },
                    "prompt": { "type": "string", "description": "Descriptive metadata (for create)" },
                    "executor": { "type": "string", "enum":["deterministic"] },
                    "enabled": { "type": "boolean" },
                    "sample_rate": { "type": "number", "minimum": 0, "maximum": 1 },
                    "scanner_id": { "type": "string", "format": "uuid", "description": "Required for delete" },
                    "result_id": { "type": "string", "format": "uuid", "description": "Required for rate_result" },
                    "rating": { "type": "string", "enum":turmeric_control::workspace::RATINGS }
                }
            }
        }),
        json!({
            "name": "run_scanner",
            "description": "Execute a deterministic scanner against a specific session_id or the top recent sessions, with PII scrubbing (requires Member role + query:write scope).",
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
    ];
    for tool in &mut tools {
        if tool["name"]
            .as_str()
            .is_some_and(|name| crate::agent::TOOLS.contains(&name))
        {
            tool["inputSchema"]["properties"]["investigation_id"] =
                json!({"type":"string","format":"uuid"});
        }
        if tool["name"] == "ai_investigate" {
            tool["inputSchema"]["properties"]["mode"] =
                json!({"type":"string","enum":["explain","investigate","reproduce"]});
        }
    }
    tools
}
