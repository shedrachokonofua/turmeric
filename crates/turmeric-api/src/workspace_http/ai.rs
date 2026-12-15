use axum::{
    Extension, Json,
    extract::{Path, State, rejection::PathRejection},
    http::StatusCode,
};
use serde::Deserialize;
use serde_json::{Value, json};
use turmeric_control::{Principal, Role, Scope};
use turmeric_derive::{analyze_root_cause, build_dossier};
use uuid::Uuid;

use crate::{AppState, Problem, debug};

use super::alerts::default_true;
use super::{parse_uuid, parse_uuid_pair, scrub_pii};

// ============================================================================
// AI Scanners / Scouts, Watch Feed & Investigator (Phase 4)
// ============================================================================

#[derive(Deserialize)]
pub(super) struct ScannerBody {
    name: String,
    kind: String,
    #[serde(default)]
    prompt: String,
    #[serde(default = "default_direct")]
    executor: String,
    #[serde(default)]
    model: String,
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default = "default_one")]
    sample_rate: f64,
    #[serde(default = "default_budget")]
    max_budget_cents: i32,
}

fn default_direct() -> String {
    "direct".to_owned()
}
fn default_one() -> f64 {
    1.0
}
fn default_budget() -> i32 {
    500
}

pub(super) async fn list_scanners(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Viewer, Scope::EventsRead)
        .await?;
    let scanners = state.control.list_scanners(project.id).await?;
    Ok(Json(json!({ "scanners": scanners })))
}

pub(super) async fn create_scanner(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Json(body): Json<ScannerBody>,
) -> Result<(StatusCode, Json<Value>), Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let created = state
        .control
        .create_scanner(turmeric_control::workspace::NewScanner {
            project_id: project.id,
            name: &body.name,
            kind: &body.kind,
            prompt: &body.prompt,
            executor: &body.executor,
            model: &body.model,
            enabled: body.enabled,
            sample_rate: body.sample_rate,
            max_budget_cents: body.max_budget_cents,
        })
        .await?;
    Ok((StatusCode::CREATED, Json(json!(created))))
}

pub(super) async fn delete_scanner(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
) -> Result<StatusCode, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    state.control.delete_scanner(project.id, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize, Default)]
pub(super) struct RunScannerBody {
    session_id: Option<String>,
    limit: Option<u64>,
}

pub(super) async fn call_llm_chat(
    system_prompt: &str,
    user_prompt: &str,
    model_override: &str,
) -> Option<String> {
    let base_url = std::env::var("TURMERIC_LLM_URL").ok()?;
    if base_url.trim().is_empty() {
        return None;
    }
    let api_key = std::env::var("TURMERIC_LLM_API_KEY").unwrap_or_default();
    let model = if !model_override.is_empty() {
        model_override.to_owned()
    } else {
        std::env::var("TURMERIC_LLM_MODEL").unwrap_or_else(|_| "gpt-4o-mini".to_owned())
    };
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .ok()?;
    let mut req = client
        .post(format!(
            "{}/v1/chat/completions",
            base_url.trim_end_matches('/')
        ))
        .json(&json!({
            "model": model,
            "temperature": 0.2,
            "messages": [
                { "role": "system", "content": system_prompt },
                { "role": "user", "content": user_prompt }
            ]
        }));
    if !api_key.is_empty() {
        req = req.bearer_auth(api_key);
    }
    let resp = req.send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let body: Value = resp.json().await.ok()?;
    body["choices"][0]["message"]["content"]
        .as_str()
        .map(str::to_owned)
}

pub(crate) async fn execute_scanner(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    scanner_id: Uuid,
    session_id: Option<&str>,
    limit: Option<u64>,
) -> Result<Value, Problem> {
    let project = state
        .control
        .resolve_project(project_id, principal, Role::Member, Scope::QueryWrite)
        .await?;
    let scanner = state.control.get_scanner(project.id, scanner_id).await?;

    let session_ids: Vec<String> = if let Some(sid) = session_id.filter(|s| !s.is_empty()) {
        vec![sid.to_owned()]
    } else {
        let sessions = debug::query_sessions(
            state,
            principal,
            project.id,
            &debug::SessionsFilter {
                limit: Some(limit.unwrap_or(5).clamp(1, 20)),
                ..Default::default()
            },
        )
        .await?;
        sessions.into_iter().map(|s| s.session_id).collect()
    };

    let mut results = Vec::new();
    let mut spent_cents: i32 = 0;

    for sid in session_ids {
        if scanner.max_budget_cents > 0 && spent_cents >= scanner.max_budget_cents {
            break;
        }
        let Ok(bundle) = debug::load_session_bundle(state, principal, project.id, &sid).await
        else {
            continue;
        };
        let dossier = build_dossier(&bundle);
        let root_cause = analyze_root_cause(&bundle);

        let system_prompt = format!(
            "You are a Turmeric {} AI session scanner. Analyze this session dossier concisely and cite exact errors, failed HTTP calls, and frustration signals. Never output personal emails, passwords, or secrets. {}",
            scanner.kind, scanner.prompt
        );

        let (raw_title, raw_summary, score, severity, cost_cents) = if let Some(llm_text) =
            call_llm_chat(&system_prompt, &dossier.markdown, &scanner.model).await
        {
            let first_line = llm_text
                .lines()
                .find(|l| !l.trim().is_empty())
                .unwrap_or("AI Scanner Finding")
                .trim_start_matches('#')
                .trim()
                .chars()
                .take(120)
                .collect::<String>();
            let score = (bundle.summary.notability as f64) / 100.0;
            let sev = if bundle.summary.error_count > 0 || bundle.summary.network_error_count > 0 {
                "high"
            } else if bundle.summary.frustration_score >= 25 {
                "medium"
            } else {
                "info"
            };
            (first_line, llm_text, score, sev, 1)
        } else {
            let score = (bundle.summary.notability as f64) / 100.0;
            let (title, summary, sev) = if let Some(top) = root_cause.findings.first() {
                (
                    top.summary.chars().take(120).collect::<String>(),
                    format!(
                        "Root-cause finding (confidence {:.0}%): {}. Session had {} errors, {} failed network calls, frustration {}/100.",
                        top.confidence * 100.0,
                        top.summary,
                        bundle.summary.error_count,
                        bundle.summary.network_error_count,
                        bundle.summary.frustration_score
                    ),
                    "high",
                )
            } else if bundle.summary.error_count > 0 || bundle.summary.network_error_count > 0 {
                (
                    format!(
                        "Session {sid}: {} JS errors, {} network errors",
                        bundle.summary.error_count, bundle.summary.network_error_count
                    ),
                    format!(
                        "Observed {} JS errors and {} failed requests between {} and {} (frustration {}/100).",
                        bundle.summary.error_count,
                        bundle.summary.network_error_count,
                        bundle.summary.entry_url,
                        bundle.summary.exit_url,
                        bundle.summary.frustration_score
                    ),
                    "medium",
                )
            } else {
                (
                    format!(
                        "Healthy session {sid} ({} events)",
                        bundle.summary.event_count
                    ),
                    format!(
                        "No errors or high frustration detected across {} pageviews and {} events.",
                        bundle.summary.pageview_count, bundle.summary.event_count
                    ),
                    "info",
                )
            };
            (title, summary, score, sev, 0)
        };

        let (title, t_scrub) = scrub_pii(&raw_title);
        let (summary, s_scrub) = scrub_pii(&raw_summary);
        let evidence = json!({
            "root_cause_findings": root_cause.findings.len(),
            "key_moments": dossier.key_moments.len(),
            "notability": bundle.summary.notability,
            "frustration_score": bundle.summary.frustration_score,
            "executor": scanner.executor,
        });
        let stored = state
            .control
            .insert_scanner_result(turmeric_control::workspace::NewScannerResult {
                scanner_id: scanner.id,
                project_id: project.id,
                session_id: &sid,
                score,
                severity,
                title: &title,
                summary: &summary,
                evidence,
                pii_redacted: t_scrub || s_scrub,
                cost_cents,
            })
            .await?;
        spent_cents += cost_cents;
        results.push(stored);
    }

    Ok(json!({ "results": results, "spent_cents": spent_cents }))
}

pub(super) async fn run_scanner(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
    body: Option<Json<RunScannerBody>>,
) -> Result<Json<Value>, Problem> {
    let (project_id, scanner_id) = parse_uuid_pair(path)?;
    let opts = body.map(|Json(b)| b).unwrap_or_default();
    Ok(Json(
        execute_scanner(
            &state,
            &principal,
            project_id,
            scanner_id,
            opts.session_id.as_deref(),
            opts.limit,
        )
        .await?,
    ))
}

pub(super) async fn list_scanner_results(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Viewer, Scope::EventsRead)
        .await?;
    let results = state.control.list_scanner_results(project.id, 100).await?;
    Ok(Json(json!({ "results": results })))
}

#[derive(Deserialize)]
pub(super) struct RateBody {
    rating: String,
}

pub(super) async fn rate_scanner_result(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<(Uuid, Uuid)>, PathRejection>,
    Json(body): Json<RateBody>,
) -> Result<Json<Value>, Problem> {
    let (project_id, id) = parse_uuid_pair(path)?;
    let project = state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    let updated = state
        .control
        .rate_scanner_result(project.id, id, &body.rating)
        .await?;
    Ok(Json(json!(updated)))
}

pub(crate) async fn build_ai_watch_feed(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
) -> Result<Value, Problem> {
    let sessions = debug::query_sessions(
        state,
        principal,
        project_id,
        &debug::SessionsFilter {
            min_notability: Some(15),
            limit: Some(15),
            ..Default::default()
        },
    )
    .await?;
    let errors = debug::query_errors(
        state,
        principal,
        project_id,
        &debug::ErrorsFilter {
            limit: Some(10),
            ..Default::default()
        },
    )
    .await?;
    let scanner_results = state
        .control
        .list_scanner_results(project_id, 20)
        .await
        .unwrap_or_default();
    Ok(json!({
        "notable_sessions": sessions,
        "top_errors": errors,
        "scanner_findings": scanner_results,
    }))
}

/// "What to watch" prioritized feed combining notable sessions, top errors, and scanner results.
pub(super) async fn ai_watch_feed(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    Ok(Json(
        build_ai_watch_feed(&state, &principal, project_id).await?,
    ))
}

#[derive(Deserialize)]
pub(super) struct InvestigateBody {
    question: String,
    session_id: Option<String>,
}

pub(crate) async fn run_ai_investigate(
    state: &AppState,
    principal: &Principal,
    project_id: Uuid,
    question: &str,
    session_id: Option<&str>,
) -> Result<Value, Problem> {
    if question.trim().is_empty() {
        return Err(Problem::bad_request("question is required"));
    }
    state
        .control
        .resolve_project(project_id, principal, Role::Viewer, Scope::EventsRead)
        .await?;

    let mut context_blocks = Vec::new();
    let mut citations = Vec::new();

    if let Some(sid) = session_id.filter(|s| !s.is_empty())
        && let Ok(bundle) = debug::load_session_bundle(state, principal, project_id, sid).await
    {
        let dossier = build_dossier(&bundle);
        let rc = analyze_root_cause(&bundle);
        context_blocks.push(format!("## Session {sid} Dossier\n{}", dossier.markdown));
        context_blocks.push(format!(
            "## Root Cause Findings\n{}",
            serde_json::to_string_pretty(&rc).unwrap_or_default()
        ));
        citations.push(json!({ "kind": "session", "id": sid }));
    }

    let recent_errors = debug::query_errors(
        state,
        principal,
        project_id,
        &debug::ErrorsFilter {
            limit: Some(10),
            ..Default::default()
        },
    )
    .await
    .unwrap_or_default();
    if !recent_errors.is_empty() {
        context_blocks.push(format!(
            "## Top Errors (7d)\n{}",
            serde_json::to_string_pretty(&recent_errors).unwrap_or_default()
        ));
        for e in recent_errors.iter().take(5) {
            citations.push(
                json!({ "kind": "error", "fingerprint": e.fingerprint, "message": e.message }),
            );
        }
    }

    let recent_sessions = debug::query_sessions(
        state,
        principal,
        project_id,
        &debug::SessionsFilter {
            limit: Some(10),
            ..Default::default()
        },
    )
    .await
    .unwrap_or_default();
    if !recent_sessions.is_empty() {
        context_blocks.push(format!(
            "## Recent Sessions (7d)\n{}",
            serde_json::to_string_pretty(&recent_sessions).unwrap_or_default()
        ));
    }

    let context = context_blocks.join("\n\n");
    let system_prompt = "You are Turmeric's Frontend Debugging Investigator. Answer the engineer's question directly using ONLY the telemetry evidence below. Cite session_ids, error fingerprints, HTTP status codes, and trace_ids. Keep it actionable.";
    let user_prompt = format!("Question: {question}\n\nTelemetry Evidence:\n{context}");

    let (answer, mode) = if let Some(llm_reply) =
        call_llm_chat(system_prompt, &user_prompt, "").await
    {
        let (clean, _) = scrub_pii(&llm_reply);
        (clean, "llm")
    } else {
        let mut lines = vec![format!(
            "Deterministic investigation for: \"{}\"",
            question.trim()
        )];
        lines.push(format!(
            "- Analyzed {} recent sessions and {} fingerprinted error groups.",
            recent_sessions.len(),
            recent_errors.len()
        ));
        for e in recent_errors.iter().take(3) {
            lines.push(format!(
                "- Top Error `{}` ({}x across {} sessions): {} — sample session `{}`",
                e.fingerprint, e.count, e.sessions_affected, e.message, e.sample_session_id
            ));
        }
        let frustrated: Vec<_> = recent_sessions
            .iter()
            .filter(|s| s.notability >= 20 || s.error_count > 0 || s.network_error_count > 0)
            .take(3)
            .collect();
        for s in frustrated {
            lines.push(format!(
                "- Notable Session `{}` (notability {}/100, frustration {}/100, {} JS errs, {} net errs) at `{}`",
                s.session_id, s.notability, s.frustration_score, s.error_count, s.network_error_count, s.exit_url
            ));
        }
        lines.push(
            "Tip: Set `TURMERIC_LLM_URL` (e.g. LiteLLM) to enable full generative synthesis, or connect your AI agent to `/mcp`."
                .to_owned(),
        );
        (lines.join("\n"), "deterministic")
    };

    Ok(json!({
        "answer": answer,
        "mode": mode,
        "citations": citations,
    }))
}

pub(super) async fn ai_investigate(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    path: Result<Path<Uuid>, PathRejection>,
    Json(body): Json<InvestigateBody>,
) -> Result<Json<Value>, Problem> {
    let project_id = parse_uuid(path)?;
    Ok(Json(
        run_ai_investigate(
            &state,
            &principal,
            project_id,
            &body.question,
            body.session_id.as_deref(),
        )
        .await?,
    ))
}
