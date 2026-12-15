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
    #[serde(default = "default_executor")]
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

fn default_executor() -> String {
    "deterministic".to_owned()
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

pub(super) async fn get_scanner(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path((project, id)): Path<(Uuid, Uuid)>,
) -> Result<Json<Value>, Problem> {
    state
        .control
        .resolve_project(project, &principal, Role::Viewer, Scope::EventsRead)
        .await?;
    Ok(Json(json!(state.control.get_scanner(project, id).await?)))
}
pub(super) async fn update_scanner(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path((project_id, id)): Path<(Uuid, Uuid)>,
    Json(b): Json<ScannerBody>,
) -> Result<Json<Value>, Problem> {
    state
        .control
        .resolve_project(project_id, &principal, Role::Member, Scope::QueryWrite)
        .await?;
    Ok(Json(json!(
        state
            .control
            .update_scanner(
                id,
                turmeric_control::workspace::NewScanner {
                    project_id,
                    name: &b.name,
                    kind: &b.kind,
                    prompt: &b.prompt,
                    executor: &b.executor,
                    model: "",
                    enabled: b.enabled,
                    sample_rate: b.sample_rate,
                    max_budget_cents: 0
                }
            )
            .await?
    )))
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
    if !scanner.enabled {
        return Err(Problem::bad_request("disabled scanner"));
    }
    for sid in session_ids {
        use sha2::{Digest, Sha256};
        let hash = Sha256::digest(format!("{}:{sid}", scanner.id));
        if f64::from(u16::from_be_bytes([hash[0], hash[1]])) / 65536. >= scanner.sample_rate {
            continue;
        }
        let bundle = debug::load_session_bundle(state, principal, project.id, &sid).await?;
        let dossier = build_dossier(&bundle);
        let root_cause = analyze_root_cause(&bundle);

        let s = &bundle.summary;
        let broken = s.error_count + s.network_error_count > 0;
        let hit = match scanner.kind.as_str() {
            "breakage" => broken,
            "frustration" => s.frustration_score > 0,
            "funnel_usability" => bundle
                .events
                .iter()
                .any(|e| e.event == "$outcome" && e.properties["ok"] == false),
            "summary" => broken || s.frustration_score > 0,
            _ => {
                return Err(Problem::bad_request(
                    "custom prompts require an external agent",
                ));
            }
        };
        if !hit {
            continue;
        }
        let score = s.notability as f64 / 100.;
        let severity = if broken { "high" } else { "medium" };
        let raw_title = format!("{} signal", scanner.kind);
        let raw_summary = format!(
            "{} exceptions, {} network failures, frustration {}/100",
            s.error_count, s.network_error_count, s.frustration_score
        );
        let cost_cents = 0;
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

        results.push(stored);
    }

    Ok(json!({ "results": results, "spent_cents": 0 }))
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
    let scanner_results = state.control.list_scanner_results(project_id, 20).await?;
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
    #[serde(default)]
    mode: crate::agent::Mode,
    finding_id: Option<Uuid>,
    question: String,
    session_id: Option<String>,
}

pub(super) async fn ai_investigate(
    State(state): State<AppState>,
    Extension(principal): Extension<Principal>,
    Path(project): Path<Uuid>,
    Json(body): Json<InvestigateBody>,
) -> Result<Json<Value>, Problem> {
    Ok(Json(
        crate::agent::submit(
            &state,
            &principal,
            project,
            &body.question,
            body.finding_id,
            body.session_id.as_deref(),
            body.mode,
        )
        .await?,
    ))
}
