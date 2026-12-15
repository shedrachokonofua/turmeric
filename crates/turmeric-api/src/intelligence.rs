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
    sqlx::query("INSERT INTO otel_export(project_id,settings) VALUES($1,$2) ON CONFLICT(project_id) DO UPDATE SET settings=excluded.settings").bind(id).bind(&settings).execute(s.control.pool()).await.map_err(db_err)?;
    Ok(Json(settings))
}
pub async fn background(s: AppState) {
    let mut evaluated = 0;
    loop {
        if let Err(e) = agent::poll(&s).await {
            tracing::warn!(error=%e,"runtime polling")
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
#[derive(clickhouse::Row, serde::Deserialize)]
struct Rate {
    category: String,
    total: u64,
    affected: u64,
    baseline: u64,
    prior: u64,
    release: String,
    sid: String,
    at_ms: i64,
}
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
        let sql="WITH toDateTime(?) AS stop,stop-INTERVAL 1 HOUR AS pivot,? AS project
 SELECT category,countIf(recent) AS total,countIf(recent AND moment>toDateTime(0)) AS affected,countIf(NOT recent) AS baseline,countIf(NOT recent AND moment>toDateTime(0)) AS prior,if(uniqExactIf(ver,recent)=1,anyIf(ver,recent),'') AS release,argMaxIf(session_id,moment,recent AND moment>toDateTime(0)) AS sid,toUnixTimestamp64Milli(maxIf(moment,recent AND moment>toDateTime(0))) AS at_ms
 FROM (SELECT session_id,ts>=pivot AS recent,max(ts) AS t,argMax(release,ts) AS ver,
 maxIf(ts,event IN ('$error_click','$api_error_click','$exception')) AS errors,
 maxIf(ts,event IN ('$rageclick','$dead_click','$slow_click')) AS friction,
 countIf(event='$outcome')>0 AS attempted,maxIf(ts,event='$outcome' AND JSONHas(properties,'ok') AND NOT JSONExtractBool(properties,'ok')) AS failed,
 maxIf(ts,event='$responsive_issue') AS responsive,
 if(empty(ver),t,maxIf(ts,event IN ('$coverage','$replay_blocked'))) AS degraded
 FROM (SELECT session_id,ts,event,properties,release FROM turmeric.events WHERE project_id=project AND ts>=pivot-INTERVAL 24 HOUR AND ts<stop
 UNION ALL SELECT session_id,ts,'$exception','{}',release FROM turmeric.errors WHERE project_id=project AND ts>=pivot-INTERVAL 24 HOUR AND ts<stop AND (kind!='console' OR level='error'))
 WHERE session_id!='' GROUP BY session_id,recent)
 ARRAY JOIN ['error_spike','frustration_spike','action_failure','responsive','instrumentation'] AS category,[errors,friction,failed,responsive,degraded] AS moment
 WHERE category!='action_failure' OR attempted GROUP BY category";
        let rates = reader
            .client()
            .query(sql)
            .bind(window)
            .bind(&ch)
            .fetch_all::<Rate>()
            .await?;
        for r in rates {
            let key = Uuid::new_v4();
            let impact = json!({"affected":r.affected,"exposed":r.total,"baseline_affected":r.prior,"baseline_exposed":r.baseline,"window_end":window,"at_ms":r.at_ms});
            let enough = r.total >= 30 && r.baseline >= 30;
            let active = enough
                && r.affected >= 3
                && r.affected as f64 / r.total as f64 > 1.5 * r.prior as f64 / r.baseline as f64;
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
            let next = transition(&status, key == fid, enough, active, &release, &r.release);
            sqlx::query("INSERT INTO findings(id,project_id,category,status,impact,release,session_id) VALUES($1,$2,$3,$4,$5,$6,NULLIF($7,'')) ON CONFLICT(project_id,category) DO UPDATE SET status=$4,impact=$5,updated_at=now(),session_id=coalesce(excluded.session_id,findings.session_id),release=CASE WHEN $8 THEN $6 ELSE findings.release END WHERE findings.impact->>'window_end' IS DISTINCT FROM ($5::jsonb)->>'window_end'").bind(fid).bind(id).bind(&r.category).bind(next).bind(&impact).bind(&r.release).bind(&r.sid).bind(active).execute(&mut *tx).await?;
            let fresh=sqlx::query("INSERT INTO finding_occurrences VALUES($1,to_timestamp($2),$3) ON CONFLICT DO NOTHING").bind(fid).bind(window as f64).bind(&impact).execute(&mut *tx).await?.rows_affected()>0;
            tx.commit().await?;
            if fresh && active && matches!(next, "detected" | "reopened") {
                for a in s.control.list_alerts(id).await?.into_iter().filter(|a| {
                    a.enabled
                        && a.kind == r.category
                        && r.affected as f64 >= a.config["threshold"].as_f64().unwrap_or(5.)
                }) {
                    sqlx::query("INSERT INTO alert_events(id,project_id,alert_id,summary,payload) VALUES($1,$2,$3,$4,$5)").bind(Uuid::new_v4()).bind(id).bind(a.id).bind(&r.category).bind(&impact).execute(db).await?;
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
