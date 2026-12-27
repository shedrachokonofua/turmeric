use crate::{AppState, Problem, agent, debug};
use axum::{
    Extension, Json, Router,
    extract::{Path, State},
    routing::get,
};
use serde_json::{Value, json};
use turmeric_control::{Principal, Role, Scope};
use uuid::Uuid;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/projects/{project}/findings", get(inbox))
        .route(
            "/api/v1/projects/{project}/findings/{id}",
            axum::routing::delete(dismiss),
        )
        .route(
            "/api/v1/projects/{project}/investigations/{id}",
            get(report).delete(cancel),
        )
        .route(
            "/api/v1/projects/{project}/otel-export",
            get(settings).put(configure),
        )
        .route(
            "/api/v1/projects/{project}/evidence/{session}",
            get(evidence),
        )
}
fn db_err(e: sqlx::Error) -> Problem {
    tracing::error!(error=%e,"intelligence storage");
    Problem::internal()
}
async fn authorize(s: &AppState, p: &Principal, id: Uuid) -> Result<(), Problem> {
    let project = s
        .control
        .resolve_project(id, p, Role::Viewer, Scope::EventsRead)
        .await?;
    if s.read_capability(&project, p).await?.is_restricted() {
        return Err(Problem::restricted_operation());
    }
    Ok(())
}
async fn evidence(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path((id, sid)): Path<(Uuid, String)>,
) -> Result<Json<Value>, Problem> {
    Ok(Json(json!(
        turmeric_derive::evidence::EvidenceBundle::session(
            &debug::load_session_bundle(&s, &p, id, &sid).await?
        )
    )))
}
async fn inbox(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>, Problem> {
    authorize(&s, &p, id).await?;
    let rows = sqlx::query_scalar::<_, Value>(
        "SELECT to_jsonb(f) FROM findings f WHERE project_id=$1 ORDER BY updated_at DESC LIMIT 100",
    )
    .bind(id)
    .fetch_all(s.control.pool())
    .await
    .map_err(db_err)?;
    Ok(Json(
        json!({"findings":rows,"capabilities":agent::runtime(&s).capabilities()}),
    ))
}
async fn dismiss(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path((project, id)): Path<(Uuid, Uuid)>,
) -> Result<Json<Value>, Problem> {
    authorize(&s, &p, project).await?;
    s.control
        .resolve_project(project, &p, Role::Member, Scope::QueryWrite)
        .await?;
    let row=sqlx::query_scalar::<_,Value>("UPDATE findings SET status='dismissed',updated_at=now() WHERE project_id=$1 AND id=$2 RETURNING to_jsonb(findings)").bind(project).bind(id).fetch_optional(s.control.pool()).await.map_err(db_err)?.ok_or_else(Problem::not_found)?;
    Ok(Json(row))
}
async fn report(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path((project, id)): Path<(Uuid, Uuid)>,
) -> Result<Json<Value>, Problem> {
    authorize(&s, &p, project).await?;
    sqlx::query_scalar::<_, Value>(
        "SELECT to_jsonb(i)-'external_run_id' FROM investigations i WHERE project_id=$1 AND id=$2",
    )
    .bind(project)
    .bind(id)
    .fetch_optional(s.control.pool())
    .await
    .map_err(db_err)?
    .map(Json)
    .ok_or_else(Problem::not_found)
}
async fn cancel(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path((project, id)): Path<(Uuid, Uuid)>,
) -> Result<Json<Value>, Problem> {
    s.control
        .resolve_project(project, &p, Role::Member, Scope::QueryWrite)
        .await?;
    let rt = agent::runtime(&s);
    let h=sqlx::query_scalar::<_,String>("SELECT external_run_id FROM investigations WHERE project_id=$1 AND id=$2 AND runtime_kind=$3 AND status IN ('queued','running') AND external_run_id IS NOT NULL").bind(project).bind(id).bind(rt.kind()).fetch_optional(s.control.pool()).await.map_err(db_err)?.ok_or_else(Problem::not_found)?;
    rt.cancel_run(&h).await.map_err(|_| Problem::internal())?;
    sqlx::query("UPDATE investigations SET status='cancelled',updated_at=now() WHERE id=$1 AND status IN ('queued','running')").bind(id).execute(s.control.pool()).await.map_err(db_err)?;
    Ok(Json(json!({"id":id,"status":"cancelled"})))
}
async fn settings(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(id): Path<Uuid>,
) -> Result<Json<Value>, Problem> {
    s.control
        .resolve_project(id, &p, Role::Viewer, Scope::ProjectsRead)
        .await?;
    Ok(Json(
        sqlx::query_scalar::<_, Value>("SELECT settings FROM otel_export WHERE project_id=$1")
            .bind(id)
            .fetch_optional(s.control.pool())
            .await
            .map_err(db_err)?
            .unwrap_or(json!({"enabled":false})),
    ))
}
async fn configure(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    Path(id): Path<Uuid>,
    Json(x): Json<Value>,
) -> Result<Json<Value>, Problem> {
    s.control
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    let mut settings = json!({"enabled":x["enabled"].as_bool().ok_or_else(||Problem::bad_request("enabled required"))?});
    for key in [
        "service_name",
        "service_namespace",
        "deployment_environment",
    ] {
        if settings["enabled"] == true || x.get(key).is_some() {
            let v = x[key]
                .as_str()
                .filter(|v| {
                    !v.is_empty()
                        && v.len() <= 64
                        && v.bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
                })
                .ok_or_else(|| Problem::bad_request(key))?;
            settings[key] = json!(v);
        }
    }
    sqlx::query("INSERT INTO otel_export(project_id,settings) VALUES($1,$2) ON CONFLICT(project_id) DO UPDATE SET settings=excluded.settings,counters=CASE WHEN otel_export.settings=excluded.settings THEN otel_export.counters ELSE '{}'::jsonb END").bind(id).bind(&settings).execute(s.control.pool()).await.map_err(db_err)?;
    Ok(Json(settings))
}
pub async fn background(s: AppState) {
    let mut evaluated = 0;
    loop {
        if let Err(e) = agent::poll(&s).await {
            tracing::warn!(error=%e,"runtime polling")
        }
        if let Err(err) = deliver_signal(&s).await {
            tracing::warn!(error=%err,"finding signal pending retry");
        }
        let hour = chrono::Utc::now().timestamp() / 3600;
        if hour != evaluated {
            match detect(&s).await {
                Ok(()) => evaluated = hour,
                Err(e) => {
                    tracing::warn!(error=%e,"detector pass");
                    tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
    }
}
mod baseline;
#[cfg(test)]
mod tests;
use baseline::{Hour, QUERY, assess};
async fn detect(s: &AppState) -> anyhow::Result<()> {
    let db = s.control.pool();
    let window = chrono::Utc::now().timestamp() / 3600 * 3600;
    for (id, ch) in sqlx::query_as::<_, (Uuid, String)>("SELECT id,ch_project_id FROM projects")
        .fetch_all(db)
        .await?
    {
        let Ok(reader) = s.project_reader(&ch) else {
            continue;
        };
        let history = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            reader
                .client()
                .query(QUERY)
                .bind(window)
                .bind(&ch)
                .fetch_all::<Hour>(),
        )
        .await;
        let Ok(Ok(history)) = history else {
            tracing::warn!(project=%id,"detector history unavailable");
            continue;
        };
        for r in assess(history, window) {
            let key = Uuid::new_v4();
            let impact = &r.impact;
            let enough = r.enough;
            let active = r.active;
            let mut tx = db.begin().await?;
            let enabled=sqlx::query_scalar::<_,bool>("INSERT INTO detectors(project_id,kind) VALUES($1,$2) ON CONFLICT(project_id,kind) DO UPDATE SET kind=excluded.kind RETURNING enabled").bind(id).bind(&r.category).fetch_one(&mut *tx).await?;
            if !enabled {
                continue;
            }
            let old = sqlx::query_as::<_, (Uuid, String, String)>(
                "SELECT id,status,release FROM findings WHERE project_id=$1 AND category=$2",
            )
            .bind(id)
            .bind(&r.category)
            .fetch_optional(&mut *tx)
            .await?;
            if old.is_none() && !active {
                tx.commit().await?;
                continue;
            }
            let (fid, status, release) = old.unwrap_or((key, "detected".into(), r.release.clone()));
            let next =
                if r.category == "telemetry_gap" && status == "monitoring" && enough && !active {
                    "resolved"
                } else {
                    transition(&status, key == fid, enough, active, &release, &r.release)
                };
            sqlx::query("INSERT INTO findings(id,project_id,category,status,impact,release,session_id) VALUES($1,$2,$3,$4,$5,$6,NULLIF($7,'')) ON CONFLICT(project_id,category) DO UPDATE SET status=$4,impact=CASE WHEN $8 THEN $5 ELSE $5::jsonb || jsonb_build_object('at_ms',findings.impact->'at_ms') END,updated_at=now(),session_id=CASE WHEN $8 THEN excluded.session_id ELSE findings.session_id END,release=CASE WHEN $8 AND $6<>'' THEN $6 ELSE findings.release END WHERE (findings.impact->>'window_end')::bigint < ($5::jsonb->>'window_end')::bigint").bind(fid).bind(id).bind(&r.category).bind(next).bind(impact).bind(&r.release).bind(&r.sid).bind(active).execute(&mut *tx).await?;
            let fresh=sqlx::query("INSERT INTO finding_occurrences VALUES($1,to_timestamp($2),$3) ON CONFLICT DO NOTHING").bind(fid).bind(window as f64).bind(impact).execute(&mut *tx).await?.rows_affected()>0;
            if fresh
                && active
                && matches!(next, "detected" | "reopened")
                && std::env::var_os("TURMERIC_SIGNAL_URL").is_some()
            {
                let body = json!({"source":"turmeric","project_id":id,"finding_id":fid,"category":r.category,"release":r.release,"impact":impact,"status":next});
                sqlx::query("INSERT INTO finding_deliveries(finding_id,window_end,body) VALUES($1,$2,$3) ON CONFLICT DO NOTHING").bind(fid).bind(window).bind(body).execute(&mut *tx).await?;
            }
            tx.commit().await?;
            if fresh && active && matches!(next, "detected" | "reopened") {
                for a in s.control.list_alerts(id).await?.into_iter().filter(|a| {
                    a.enabled
                        && a.kind == r.category
                        && r.affected as f64 >= a.config["threshold"].as_f64().unwrap_or(5.)
                }) {
                    sqlx::query("INSERT INTO alert_events(id,project_id,alert_id,summary,payload) VALUES($1,$2,$3,$4,$5)").bind(Uuid::new_v4()).bind(id).bind(a.id).bind(&r.category).bind(impact).execute(db).await?;
                    if !a.webhook_url.is_empty() {
                        let delivered = async {
                            reqwest::Client::builder()
                                .https_only(true)
                                .redirect(reqwest::redirect::Policy::none())
                                .timeout(std::time::Duration::from_secs(5))
                                .build()?
                                .post(&a.webhook_url)
                                .json(&json!({"finding_id":fid,"impact":impact}))
                                .send()
                                .await?
                                .error_for_status()?;
                            anyhow::Ok(())
                        }
                        .await;
                        if let Err(e) = delivered {
                            tracing::warn!(error=%e, alert_id=%a.id, finding_id=%fid, "alert webhook delivery failed");
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn transition(
    status: &str,
    new_finding: bool,
    enough: bool,
    active: bool,
    release: &str,
    current: &str,
) -> &'static str {
    if status == "dismissed" {
        "dismissed"
    } else if !enough {
        "insufficient_evidence"
    } else if active {
        if status == "resolved" {
            "reopened"
        } else if new_finding {
            "detected"
        } else {
            "confirmed"
        }
    } else if status == "resolved"
        || status == "monitoring"
            && !release.is_empty()
            && !current.is_empty()
            && current != release
    {
        "resolved"
    } else {
        "monitoring"
    }
}

#[test]
fn recovery_needs_a_new_known_release() {
    assert_eq!(
        transition("detected", false, true, true, "v1", "v1"),
        "confirmed"
    );
    assert_eq!(
        transition("confirmed", false, true, false, "v1", "v2"),
        "monitoring"
    );
    for version in ["", "v1"] {
        assert_eq!(
            transition("monitoring", false, true, false, "v1", version),
            "monitoring"
        );
    }
    assert_eq!(
        transition("monitoring", false, false, false, "v1", "v2"),
        "insufficient_evidence"
    );
    assert_eq!(
        transition("monitoring", false, true, false, "v1", "v2"),
        "resolved"
    );
    assert_eq!(
        transition("resolved", false, true, true, "v1", "v2"),
        "reopened"
    );
    assert_eq!(
        transition("dismissed", false, true, true, "v1", "v2"),
        "dismissed"
    );
}

async fn deliver_signal(s: &AppState) -> anyhow::Result<()> {
    use hmac::{Hmac, KeyInit, Mac};
    let (Ok(url), Ok(key)) = (
        std::env::var("TURMERIC_SIGNAL_URL"),
        std::env::var("TURMERIC_SIGNAL_KEY"),
    ) else {
        return Ok(());
    };
    anyhow::ensure!(!key.is_empty(), "empty signal key");
    let db = s.control.pool();
    let Some((fid,end,body))=sqlx::query_as::<_,(Uuid,i64,Value)>(
        "UPDATE finding_deliveries SET attempts=attempts+1,retry_at=now()+interval '15 seconds'*(1<<attempts)
         WHERE (finding_id,window_end)=(SELECT finding_id,window_end FROM finding_deliveries
            WHERE attempts<5 AND retry_at<=now() ORDER BY retry_at LIMIT 1 FOR UPDATE SKIP LOCKED)
         RETURNING finding_id,window_end,body"
    ).fetch_optional(db).await? else{return Ok(())};
    let bytes = serde_json::to_vec(&body)?;
    let timestamp = chrono::Utc::now().timestamp().to_string();
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(key.as_bytes())
        .map_err(|_| anyhow::anyhow!("invalid signal key"))?;
    mac.update(timestamp.as_bytes());
    mac.update(b".");
    mac.update(&bytes);
    use std::fmt::Write;
    let mut signature = String::from("sha256=");
    for byte in mac.finalize().into_bytes() {
        write!(signature, "{byte:02x}")?;
    }
    let response = reqwest::Client::builder()
        .https_only(true)
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(5))
        .build()?
        .post(url)
        .header("Content-Type", "application/json")
        .header("X-Daimyo-Timestamp", timestamp)
        .header("X-Daimyo-Signature", signature)
        .header("Idempotency-Key", format!("{fid}-{end}"))
        .body(bytes)
        .send()
        .await?;
    anyhow::ensure!(
        response.status().is_success() || response.status().as_u16() == 409,
        "signal rejected"
    );
    sqlx::query("DELETE FROM finding_deliveries WHERE finding_id=$1 AND window_end=$2")
        .bind(fid)
        .bind(end)
        .execute(db)
        .await?;
    Ok(())
}
