use chrono::{Duration, Utc};
use serde_json::{Value, json};
use turmeric_control::{DefinitionKind, Principal, Role, Scope};
use turmeric_derive::{analyze_root_cause, build_dossier, build_repro_bundle};
use turmeric_query::{CompileContext, DefinitionInput, compile_resolved};

use crate::{
    AppState, Problem, control, debug, definitions, events, replay, sourcemaps, sql, workspace_http,
};

use super::{
    opt_datetime, opt_str, opt_uuid, parse_definition_kind, require_project_id, require_str,
    require_uuid,
};

pub(super) async fn dispatch_tool(
    state: &AppState,
    principal: &Principal,
    name: &str,
    args: Value,
) -> Result<Value, Problem> {
    if crate::agent::investigator(principal) {
        if !crate::agent::TOOLS.contains(&name) {
            return Err(Problem::forbidden());
        }
        let project = require_project_id(&args)?;
        let session = require_str(&args, "session_id")?;
        let run = require_uuid(&args, "investigation_id")?;
        state
            .control
            .resolve_project(project, principal, Role::Viewer, Scope::EventsRead)
            .await?;
        let turmeric_control::Actor::Workload(sub) = &principal.actor else {
            return Err(Problem::forbidden());
        };
        let task = sub
            .strip_prefix("task:")
            .and_then(|v| v.rsplit('/').next())
            .ok_or_else(Problem::forbidden)?;
        let grant=sqlx::query("UPDATE investigations SET calls=calls+1 WHERE id=$1 AND project_id=$2 AND session_id=$3 AND status IN ('queued','running') AND deadline>now() AND calls<12 AND external_run_id=$4 AND workload_prefix||external_run_id=$5 AND runtime_kind='daimyo'").bind(run).bind(project).bind(session).bind(task).bind(sub).execute(state.control.pool()).await.map_err(|_|Problem::internal())?;
        if grant.rows_affected() == 0 {
            return Err(Problem::forbidden());
        }
    }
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

        "get_evidence" | "inspect_interaction" => {
            let id = require_project_id(&args)?;
            let sid = require_str(&args, "session_id")?;
            let b = debug::load_session_bundle(state, principal, id, &sid).await?;
            if name == "inspect_interaction" {
                let key = require_uuid(&args, "interaction_id")?.to_string();
                let events: Vec<_> = b
                    .events
                    .iter()
                    .filter(|e| e.properties["$interaction_id"] == key)
                    .take(100)
                    .collect();
                let requests: Vec<_> = b
                    .network
                    .iter()
                    .filter(|e| e.interaction_id == key)
                    .take(100)
                    .collect();
                let errors: Vec<_> = b
                    .errors
                    .iter()
                    .filter(|e| e.interaction_id == key)
                    .take(100)
                    .collect();
                let traces:Vec<_>=b.traces.iter().filter(|t|!t.trace_id.is_empty()&&(
                    requests.iter().any(|r|r.trace_id==t.trace_id)||errors.iter().any(|e|e.trace_id==t.trace_id)
                )).take(50).map(|t|json!({"trace_id":t.trace_id,"span_id":t.span_id,"parent":t.parent_span_id,"service":t.service_name,"ms":t.duration_ms,"status":t.status_code})).collect();
                let mut changes = Value::Null;
                if b.summary.replay_chunks > 0
                    && let Some(event) = events.first()
                {
                    let start = event.ts.timestamp_millis();
                    let params = replay::ReplayInspectParams {
                        mode: Some("timeline".into()),
                        diff_only: true,
                        since_ms: Some(start),
                        until_ms: Some(start + 5000),
                        max_items: Some(40),
                        max_bytes: Some(8192),
                        ..Default::default()
                    };
                    if let Ok(Ok(view)) = tokio::time::timeout(
                        std::time::Duration::from_secs(8),
                        replay::inspect_session_replay(state, principal, id, &sid, &params),
                    )
                    .await
                    {
                        changes = json!({"provenance":"correlated","changes":view["timeline"],"coverage":view["coverage"],"truncated":view["truncated"]});
                    }
                }
                return Ok(json!({
                    "provenance":"directly_linked","coverage":{"events_loaded":b.events.len(),"replay_chunks":b.summary.replay_chunks,"dom_available":!changes.is_null()},
                    "events":events.iter().map(|e|json!({"uuid":e.uuid,"ts":e.ts,"event":e.event})).collect::<Vec<_>>(),
                    "network":requests.iter().map(|e|json!({"uuid":e.uuid,"ts":e.ts,"status":e.status,"duration_ms":e.duration_ms,"trace_id":e.trace_id})).collect::<Vec<_>>(),
                    "errors":errors.iter().map(|e|json!({"uuid":e.uuid,"ts":e.ts,"trace_id":e.trace_id})).collect::<Vec<_>>(),
                    "spans":traces,"dom":changes
                }));
            }
            let evidence = turmeric_derive::evidence::EvidenceBundle::session(&b);
            if args.get("uuid").is_some() {
                let uuid = require_uuid(&args, "uuid")?;
                return evidence
                    .observations
                    .iter()
                    .find(|r| r.reference.uuid == uuid)
                    .map(|r| json!(r))
                    .ok_or_else(Problem::not_found);
            }
            Ok(json!(evidence))
        }
        "inspect_replay" | "diff_dom" => {
            let project_id = require_project_id(&args)?;
            let session_id = require_str(&args, "session_id")?;
            let params = replay::ReplayInspectParams {
                diff_only: name == "diff_dom",
                mode: if name == "diff_dom" {
                    Some("timeline".into())
                } else if args.get("at_ms").is_some() {
                    Some("dom_snapshot".into())
                } else {
                    opt_str(&args, "mode")
                },
                at_ms: args["at_ms"].as_i64(),
                node_id: args["node_id"].as_i64(),
                selector: opt_str(&args, "selector"),
                search_text: opt_str(&args, "search_text"),
                ancestor_levels: args["ancestor_levels"].as_u64().unwrap_or(0) as usize,
                max_depth: args["max_depth"].as_u64().unwrap_or(32) as usize,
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
            if name == "diff_dom"
                && (!matches!((params.since_ms,params.until_ms),(Some(a),Some(b)) if a<=b)
                    || params.at_ms.is_some())
            {
                return Err(Problem::bad_request(
                    "diff_dom needs ordered since_ms and until_ms",
                ));
            }
            let mut result = tokio::time::timeout(
                std::time::Duration::from_secs(20),
                replay::inspect_session_replay(state, principal, project_id, &session_id, &params),
            )
            .await
            .map_err(|_| Problem::internal())??;
            if name == "diff_dom" {
                let mut changes = result["timeline"].take();
                if let Some(rows) = changes.as_array_mut() {
                    rows.retain(|r| r["kind"].as_str().is_some_and(|s| s.starts_with("dom_")))
                }
                result["changes"] = changes;
                result["mode"] = "diff_dom".into();
            }
            Ok(result)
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
                    "columns": ["project_id", "uuid", "session_id", "distinct_id", "ts", "method", "url", "host", "path", "status", "initiator", "duration", "request_headers", "response_headers", "request_body", "response_body", "trace_id", "span_id", "error","interaction_id"]
                },
                "turmeric.errors": {
                    "description": "Captured browser exceptions, unhandled rejections, and console entries with fingerprints and symbolicated stack traces",
                    "columns": ["project_id", "uuid", "session_id", "distinct_id", "ts", "kind", "level", "type", "message", "raw_stack", "symbolicated_stack", "fingerprint", "release", "url", "trace_id", "count","interaction_id"]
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
            "insight_examples": insight_examples(),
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
            crate::agent::submit(
                state,
                principal,
                project_id,
                &question,
                None,
                session_id.as_deref(),
                serde_json::from_value(args.get("mode").cloned().unwrap_or(json!("investigate")))
                    .map_err(|_| Problem::bad_request("invalid mode"))?,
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
                        opt_str(&args, "executor").unwrap_or_else(|| "deterministic".to_owned());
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
                        .create_scanner(turmeric_control::workspace::NewScanner {
                            project_id: project.id,
                            name: &name,
                            kind: &kind,
                            prompt: &prompt,
                            executor: &executor,
                            model: &model,
                            enabled,
                            sample_rate,
                            max_budget_cents,
                        })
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
                        .create_annotation(turmeric_control::workspace::NewAnnotation {
                            project_id: project.id,
                            dashboard_id,
                            ts,
                            title: &title,
                            body: &body,
                            kind: &ann_kind,
                            created_by: &actor,
                        })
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

fn insight_examples() -> Value {
    let event = json!({"source":"event","name":"$pageview"});
    let range = json!({"type":"relative","count":14,"unit":"day"});
    let example =
        |insight: Value| json!({"version":1,"date_range":range,"interval":"day","insight":insight});
    json!({
    "trends":example(json!({"kind":"trends","series":[{"source":"event","name":"$pageview","math":{"type":"total"}}],"display":"line"})),
    "funnels":example(json!({"kind":"funnels","steps":[event,{"source":"event","name":"$autocapture"}],"order":"strict","conversion_window":{"count":1,"unit":"hour"}})),
    "retention":example(json!({"kind":"retention","start":event,"returning":event,"unit":"day","aggregation":{"by":"person"}}))
    })
}
#[test]
fn advertised_examples_compile() {
    for example in insight_examples().as_object().unwrap().values() {
        let insight = turmeric_query::parse(&serde_json::to_vec(example).unwrap()).unwrap();
        turmeric_query::compile(
            &insight,
            CompileContext {
                project_id: "example",
                timezone: "UTC",
                now: Utc::now(),
                test_account_filters: &[],
            },
        )
        .unwrap();
    }
}
