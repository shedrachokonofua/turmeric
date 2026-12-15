use crate::{AppState, Problem, debug};
use axum::http::StatusCode;
use futures_util::future::BoxFuture;
use serde::Deserialize;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use turmeric_control::{Principal, Role, Scope};
use turmeric_derive::evidence::EvidenceBundle;
use uuid::Uuid;

#[derive(Debug, Default, Clone, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Config {
    #[default]
    None,
    Daimyo {
        daimyo: DaimyoConfig,
    },
}
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct DaimyoConfig {
    endpoint: String,
    org: String,
    #[serde(default = "project")]
    project: String,
    agent: String,
    #[serde(default = "operation")]
    operation: String,
    timeout_secs: u64,
}
fn project() -> String {
    "turmeric".into()
}
fn operation() -> String {
    "investigate".into()
}
impl Config {
    pub fn build(self) -> anyhow::Result<Arc<dyn AgentRuntime>> {
        match self {
            Self::None => Ok(Arc::new(NoneRuntime)),
            Self::Daimyo { daimyo: c } => {
                anyhow::ensure!(
                    (1..=3600).contains(&c.timeout_secs),
                    "invalid runtime timeout"
                );
                url::Url::parse(&c.endpoint)?;
                let token = std::env::var("TURMERIC_DAIMYO_TOKEN")?;
                anyhow::ensure!(!token.trim().is_empty(), "missing Daimyo token");
                Ok(Arc::new(DaimyoRuntime {
                    c,
                    token,
                    cache: Default::default(),
                    http: DaimyoRuntime::client()?,
                }))
            }
        }
    }
}
pub const TOOLS: &[&str] = &[
    "get_evidence",
    "inspect_interaction",
    "inspect_replay",
    "diff_dom",
    "root_cause",
];
#[derive(Clone, Copy, Debug, Default, serde::Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    Explain,
    #[default]
    Investigate,
    Reproduce,
}
impl Mode {
    fn suffix(self) -> &'static str {
        match self {
            Self::Explain => "-explain",
            Self::Investigate => "",
            Self::Reproduce => "-reproduce",
        }
    }
}
pub fn investigator(p: &Principal) -> bool {
    matches!(&p.actor,turmeric_control::Actor::Workload(sub) if sub.split('/').nth(2).is_some_and(|v|v.starts_with("turmeric-investigator")))
        || p.client_id.as_deref() == Some("turmeric-investigator")
}
pub type RunHandle = String;
pub struct RunStatus {
    pub status: &'static str,
    pub report: Value,
}
pub struct InvestigationRequest {
    pub id: Uuid,
    pub input: Value,
}
pub type RuntimeResult<'a, T> = BoxFuture<'a, anyhow::Result<T>>;
pub trait AgentRuntime: Send + Sync {
    fn kind(&self) -> &'static str;
    fn timeout_secs(&self) -> u64 {
        120
    }
    fn workload_prefix(&self, _: Mode) -> Option<String> {
        None
    }
    fn capabilities(&self) -> Value {
        json!({"runtime":self.kind(),"enabled":self.kind()!="none","mcp":"/mcp"})
    }
    fn submit_investigation(&self, req: InvestigationRequest) -> RuntimeResult<'_, RunHandle>;
    fn poll_run<'a>(&'a self, id: &'a str) -> RuntimeResult<'a, RunStatus>;
    fn cancel_run<'a>(&'a self, id: &'a str) -> RuntimeResult<'a, ()>;
}
pub struct NoneRuntime;
fn disabled<T: Send + 'static>() -> RuntimeResult<'static, T> {
    Box::pin(async { anyhow::bail!("no agent runtime configured") })
}
impl AgentRuntime for NoneRuntime {
    fn kind(&self) -> &'static str {
        "none"
    }
    fn submit_investigation(&self, _: InvestigationRequest) -> RuntimeResult<'_, RunHandle> {
        disabled()
    }
    fn poll_run(&self, _: &str) -> RuntimeResult<'_, RunStatus> {
        disabled()
    }
    fn cancel_run(&self, _: &str) -> RuntimeResult<'_, ()> {
        disabled()
    }
}
pub struct DaimyoRuntime {
    c: DaimyoConfig,
    http: reqwest::Client,
    token: String,
    cache: tokio::sync::Mutex<Option<(std::time::Instant, String)>>,
}
impl DaimyoRuntime {
    fn client() -> anyhow::Result<reqwest::Client> {
        turmeric_objects::ensure_crypto_provider();
        Ok(reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()?)
    }
    async fn bearer(&self) -> anyhow::Result<String> {
        let Ok(url) = std::env::var("TURMERIC_DAIMYO_OAUTH_URL") else {
            return Ok(self.token.clone());
        };
        let mut cache = self.cache.lock().await;
        if let Some((until, token)) = &*cache
            && *until > std::time::Instant::now()
        {
            return Ok(token.clone());
        }
        anyhow::ensure!(url.starts_with("https://"), "Daimyo OAuth requires HTTPS");
        let response = self
            .http
            .post(url)
            .form(&[
                ("grant_type", "client_credentials"),
                ("client_id", "turmeric-runtime"),
                ("client_secret", &self.token),
            ])
            .send()
            .await?
            .error_for_status()?
            .json::<Value>()
            .await?;
        let token = response["access_token"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow::anyhow!("missing access token"))?
            .to_owned();
        let ttl = response["expires_in"]
            .as_u64()
            .unwrap_or(60)
            .min(300)
            .saturating_sub(20);
        *cache = Some((
            std::time::Instant::now() + Duration::from_secs(ttl),
            token.clone(),
        ));
        Ok(token)
    }
    async fn send(&self, r: reqwest::RequestBuilder) -> anyhow::Result<Value> {
        let mut resp = r
            .bearer_auth(self.bearer().await?)
            .send()
            .await?
            .error_for_status()?;
        let mut bytes = Vec::new();
        while let Some(chunk) = resp.chunk().await? {
            anyhow::ensure!(bytes.len() + chunk.len() <= 262144, "oversize task");
            bytes.extend(chunk)
        }
        Ok(serde_json::from_slice(&bytes)?)
    }
}
impl AgentRuntime for DaimyoRuntime {
    fn workload_prefix(&self, mode: Mode) -> Option<String> {
        Some(format!(
            "task:{}/{}/{}{}/",
            self.c.org,
            self.c.project,
            self.c.agent,
            mode.suffix()
        ))
    }
    fn timeout_secs(&self) -> u64 {
        self.c.timeout_secs
    }
    fn kind(&self) -> &'static str {
        "daimyo"
    }
    fn submit_investigation(&self, req: InvestigationRequest) -> RuntimeResult<'_, RunHandle> {
        Box::pin(async move {
            let c = &self.c;
            let mode =
                serde_json::from_value::<Mode>(req.input["mode"].clone()).unwrap_or_default();
            let url = format!(
                "{}/v1/orgs/{}/projects/{}/agents/{}{}/operations/{}/tasks",
                c.endpoint.trim_end_matches('/'),
                c.org,
                c.project,
                c.agent,
                mode.suffix(),
                c.operation
            );
            let request = || {
                self.http
                    .post(&url)
                    .header("Idempotency-Key", req.id.to_string())
                    .json(&json!({"input":req.input,"deadline":format!("{}s",c.timeout_secs)}))
            };
            let doc = match self.send(request()).await {
                Err(e)
                    if e.downcast_ref::<reqwest::Error>().is_some_and(|err| {
                        err.is_timeout()
                            || err.is_connect()
                            || err.status().is_some_and(|code| code.is_server_error())
                    }) =>
                {
                    tokio::time::sleep(Duration::from_millis(350)).await;
                    self.send(request()).await?
                }
                other => other?,
            };
            Ok(doc["id"]
                .as_str()
                .filter(|id| id.len() == 26 && id.bytes().all(|b| b.is_ascii_alphanumeric()))
                .ok_or_else(|| anyhow::anyhow!("missing task id"))?
                .into())
        })
    }
    fn poll_run<'a>(&'a self, id: &'a str) -> RuntimeResult<'a, RunStatus> {
        Box::pin(async move {
            let doc = self
                .send(self.http.get(format!(
                    "{}/v1/tasks/{id}",
                    self.c.endpoint.trim_end_matches('/')
                )))
                .await?;
            let status = match doc["state"]
                .as_str()
                .unwrap_or_default()
                .to_ascii_lowercase()
                .as_str()
            {
                "pending" | "admitted" | "starting" => "queued",
                "running" | "canceling" => "running",
                "succeeded" => "completed",
                "canceled" => "cancelled",
                _ => "failed",
            };
            Ok(RunStatus {
                status,
                report: doc["result"].clone(),
            })
        })
    }
    fn cancel_run<'a>(&'a self, id: &'a str) -> RuntimeResult<'a, ()> {
        Box::pin(async move {
            self.send(self.http.post(format!(
                "{}/v1/tasks/{id}:cancel",
                self.c.endpoint.trim_end_matches('/')
            )))
            .await?;
            Ok(())
        })
    }
}
pub fn runtime(s: &AppState) -> &dyn AgentRuntime {
    s.agent_runtime.as_deref().unwrap_or(&NoneRuntime)
}
pub async fn submit(
    s: &AppState,
    p: &Principal,
    project: Uuid,
    question: &str,
    finding: Option<Uuid>,
    sid: Option<&str>,
    mode: Mode,
) -> Result<Value, Problem> {
    s.control
        .resolve_project(project, p, Role::Member, Scope::QueryWrite)
        .await?;
    let rt = runtime(s);
    if rt.kind() == "none" {
        return Err(Problem::new(
            StatusCode::NOT_IMPLEMENTED,
            "Agent disabled",
            "runtime: none. Use deterministic evidence or /mcp",
        ));
    }
    if question.trim().is_empty() || question.len() > 4096 {
        return Err(Problem::bad_request("invalid question"));
    }
    let session = if let Some(v) = sid {
        v.to_owned()
    } else {
        debug::query_sessions(
            s,
            p,
            project,
            &debug::SessionsFilter {
                limit: Some(1),
                ..Default::default()
            },
        )
        .await?
        .into_iter()
        .next()
        .ok_or_else(Problem::not_found)?
        .session_id
    };
    let mut bundle =
        EvidenceBundle::session(&debug::load_session_bundle(s, p, project, &session).await?);
    let id = Uuid::new_v4();
    let db = s.control.pool();
    if let Some(fid) = finding {
        let (category, impact) = sqlx::query_as::<_, (String, Value)>(
            "SELECT category,impact FROM findings WHERE project_id=$1 AND id=$2 AND session_id=$3",
        )
        .bind(project)
        .bind(fid)
        .bind(&session)
        .fetch_optional(db)
        .await
        .map_err(|_| Problem::internal())?
        .ok_or_else(Problem::not_found)?;
        bundle.finding_id = finding;
        bundle.category = category;
        bundle.impact = impact;
    }
    sqlx::query(
        "INSERT INTO investigations(mode,workload_prefix,deadline,finding_id,id,project_id,session_id,question,runtime_kind,status,evidence_refs)
         VALUES($9,$10,now()+make_interval(secs => $8),$7,$1,$2,$3,$4,$5,'queued',$6)"
    )
    .bind(id).bind(project).bind(&session).bind(question).bind(rt.kind())
    .bind(json!(bundle.evidence_refs)).bind(finding).bind(rt.timeout_secs() as f64).bind(json!(mode).as_str()).bind(rt.workload_prefix(mode))
    .execute(db).await.map_err(|_|Problem::internal())?;
    let mut input = json!({
        "mode":mode,
        "question":question,
        "bundle":bundle,
        "budget":{"max_calls":12},
        "mcp":{
            "server":"turmeric",
            "workload":rt.workload_prefix(mode),
            "session_id":session,
            "project_id":project,
            "tools":TOOLS,
            "read_only":true,
            "investigation_id":id
        }
    });
    input["prompt"] = json!(serde_json::to_string(&input).map_err(|_| Problem::internal())?);
    let result = rt
        .submit_investigation(InvestigationRequest { id, input })
        .await;
    let failed = result.is_err();
    sqlx::query("UPDATE investigations SET external_run_id=$2,status=$3,error=$4 WHERE id=$1")
        .bind(id)
        .bind(result.ok())
        .bind(if failed { "failed" } else { "queued" })
        .bind(failed.then_some("submission failed"))
        .execute(db)
        .await
        .map_err(|_| Problem::internal())?;
    if failed {
        return Err(Problem::new(
            StatusCode::BAD_GATEWAY,
            "Dispatch failed",
            "Daimyo did not acknowledge task",
        ));
    }
    Ok(json!({"id":id,"runtime":rt.kind(),"status":"queued"}))
}
pub async fn poll(s: &AppState) -> anyhow::Result<()> {
    let rt = runtime(s);
    sqlx::query("UPDATE investigations SET status='failed',error='runtime deadline exceeded',updated_at=now() WHERE status IN ('queued','running') AND deadline < now() - interval '30 seconds'").execute(s.control.pool()).await?;
    let rows = sqlx::query_as::<_,(Uuid,String,Value,String)>("SELECT i.id,i.external_run_id,i.evidence_refs,p.ch_project_id FROM investigations i JOIN projects p ON p.id=i.project_id WHERE runtime_kind=$1 AND status IN ('queued','running') AND external_run_id IS NOT NULL ORDER BY updated_at LIMIT 16").bind(rt.kind()).fetch_all(s.control.pool()).await?;
    for (id, handle, refs, ch) in rows {
        let Ok(run) = rt.poll_run(&handle).await else {
            continue;
        };
        let mut verified = false;
        let mut unsupported = vec![];
        if run.status == "completed" {
            let reader = s
                .project_reader(&ch)
                .map_err(|_| anyhow::anyhow!("reader unavailable"))?;
            let citations = run.report["citations"].as_array();
            if let Some(items) = citations.filter(|c| !c.is_empty() && c.len() <= 100) {
                for cite in items {
                    let mut found = false;
                    if refs.as_array().is_some_and(|a| a.contains(cite))
                        && let Ok(r) = serde_json::from_value::<
                            turmeric_derive::evidence::EvidenceRef,
                        >(cite.clone())
                        && let Some(table) = match r.channel.as_str() {
                            "event" => Some("events"),
                            "error" => Some("errors"),
                            "network" => Some("network"),
                            _ => None,
                        }
                    {
                        found = reader
                            .client()
                            .query(&format!(
                                "SELECT count() FROM turmeric.{table} WHERE project_id=? AND session_id=? AND uuid=toUUID(?)"
                            ))
                            .bind(&ch)
                            .bind(r.session_id)
                            .bind(r.uuid.to_string())
                            .fetch_one::<u64>()
                            .await
                            .unwrap_or(0)
                            > 0;
                    }
                    if !found {
                        unsupported.push(cite)
                    }
                }
                verified = unsupported.is_empty();
            }
        }
        sqlx::query("UPDATE investigations SET status=$2,report_json=$3,verified=$4,updated_at=now() WHERE id=$1 AND status IN ('queued','running')").bind(id).bind(run.status).bind(json!({"report":run.report,"unsupported_citations":unsupported})).bind(verified).execute(s.control.pool()).await?;
    }
    Ok(())
}

#[tokio::test]
async fn standalone_never_synthesizes_a_report() {
    let rt = Config::default().build().unwrap();
    assert_eq!(
        rt.capabilities(),
        json!({"runtime":"none","enabled":false,"mcp":"/mcp"})
    );
    assert!(
        rt.submit_investigation(InvestigationRequest {
            id: Uuid::nil(),
            input: Value::Null
        })
        .await
        .is_err()
    );
    assert!(rt.poll_run("absent").await.is_err());
    assert!(rt.cancel_run("absent").await.is_err());
}

#[tokio::test]
async fn daimyo_task_contract() {
    use axum::{
        Json, Router,
        routing::{get, post},
    };
    const TASK: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
    let app = Router::new()
        .route(
            "/v1/orgs/home/projects/web/agents/inspector/operations/investigate/tasks",
            post(
                |headers: axum::http::HeaderMap, Json(body): Json<Value>| async move {
                    assert_eq!(headers["Idempotency-Key"], Uuid::nil().to_string());
                    assert_eq!(body["deadline"], "120s");
                    assert_eq!(body["input"]["question"], "Why?");
                    Json(json!({"id":TASK,"state":"pending"}))
                },
            ),
        )
        .route(
            &format!("/v1/tasks/{TASK}"),
            get(|| async { Json(json!({"state":"succeeded","result":{"summary":"done"}})) }),
        )
        .route(
            &format!("/v1/tasks/{TASK}:cancel"),
            post(|| async { Json(json!({"state":"canceling"})) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let runtime = DaimyoRuntime {
        c: DaimyoConfig {
            endpoint,
            org: "home".into(),
            project: "web".into(),
            agent: "inspector".into(),
            operation: "investigate".into(),
            timeout_secs: 120,
        },
        token: "fixture".into(),
        cache: Default::default(),
        http: DaimyoRuntime::client().unwrap(),
    };
    let handle = runtime
        .submit_investigation(InvestigationRequest {
            id: Uuid::nil(),
            input: json!({"question":"Why?"}),
        })
        .await
        .unwrap();
    assert_eq!(handle, TASK);
    let run = runtime.poll_run(&handle).await.unwrap();
    assert_eq!(run.status, "completed");
    assert_eq!(run.report["summary"], "done");
    runtime.cancel_run(&handle).await.unwrap();
    server.abort();
}
