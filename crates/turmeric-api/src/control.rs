//! Control resources. Authentication is shared with the read API; authorization
//! stays explicit at each resource boundary. No credential material is listed.
use crate::{AppState, Problem};
use axum::{
    Extension, Json, Router,
    extract::{
        Path, Query, State,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{delete, get, patch, post},
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use turmeric_control::*;
use uuid::Uuid;

type ApiResult = Result<Response, Problem>;
type Body<T> = Result<Json<T>, JsonRejection>;
type Params<T> = Result<Path<T>, PathRejection>;
type Search<T> = Result<Query<T>, QueryRejection>;
fn body<T>(value: Body<T>) -> Result<T, Problem> {
    value
        .map(|Json(v)| v)
        .map_err(|e| Problem::bad_request(e.body_text()))
}
fn path<T>(value: Params<T>) -> Result<T, Problem> {
    value
        .map(|Path(v)| v)
        .map_err(|e| Problem::bad_request(e.body_text()))
}
fn query<T>(value: Search<T>) -> Result<T, Problem> {
    value
        .map(|Query(v)| v)
        .map_err(|e| Problem::bad_request(e.body_text()))
}
fn db(s: &AppState) -> &Control {
    &s.control
}
fn ok(value: Value) -> Response {
    Json(value).into_response()
}
fn created(value: Value) -> Response {
    (StatusCode::CREATED, Json(value)).into_response()
}
fn empty() -> Response {
    StatusCode::NO_CONTENT.into_response()
}
impl From<Error> for Problem {
    fn from(error: Error) -> Self {
        match error {
            Error::NotFound(_) => Self::not_found(),
            Error::Unauthorized => Self::forbidden(),
            Error::Invalid(detail) => Self::bad_request(detail),
            Error::Conflict(detail) => Self {
                status: StatusCode::CONFLICT,
                title: "Conflict",
                detail,
            },
            Error::Unavailable | Error::AccessUnavailable(_) => Self::unavailable(),
            Error::LeaseLost => Self {
                status: StatusCode::CONFLICT,
                title: "Conflict",
                detail: "the query lease is no longer held".into(),
            },
            Error::Database(_) => Self::internal(),
        }
    }
}
fn org_access(p: &Principal, org: Uuid, role: Role, scope: Scope) -> Result<(), Problem> {
    if p.org != org && p.actor != Actor::Platform {
        return Err(Problem::not_found());
    }
    require(p, role, scope, org)?;
    Ok(())
}
// Project-pinned credentials cannot administer org-wide identity resources.
fn identity_access(p: &Principal, org: Uuid, scope: Scope) -> Result<(), Problem> {
    org_access(p, org, Role::Admin, scope)?;
    if p.project.is_some() {
        return Err(Problem::forbidden());
    }
    Ok(())
}
pub fn routes() -> Router<AppState> {
    Router::new()
        .merge(crate::definitions::routes())
        .merge(crate::queries::routes())
        .merge(crate::erasures_http::routes())
        .route("/api/v1/orgs", get(orgs).post(create_org))
        .route("/api/v1/orgs/{org}", get(read_org).patch(update_org))
        .route("/api/v1/orgs/{org}/members", get(members).post(add_member))
        .route(
            "/api/v1/orgs/{org}/members/{user}",
            patch(update_member).delete(delete_member),
        )
        .route(
            "/api/v1/orgs/{org}/service-accounts",
            get(accounts).post(create_account),
        )
        .route(
            "/api/v1/orgs/{org}/service-accounts/{id}",
            patch(disable_account),
        )
        .route(
            "/api/v1/orgs/{org}/api-tokens",
            get(tokens).post(create_token),
        )
        .route("/api/v1/orgs/{org}/api-tokens/{id}", delete(revoke_token))
        .route(
            "/api/v1/orgs/{org}/projects",
            get(projects).post(create_project),
        )
        .route(
            "/api/v1/projects/{project}",
            get(read_project).patch(update_project),
        )
        .route("/api/v1/projects/{project}/signing-keys", get(keys))
        .route(
            "/api/v1/projects/{project}/signing-keys:rotate",
            post(rotate),
        )
        .route(
            "/api/v1/projects/{project}/signing-keys/{kid}/revoke",
            post(revoke_key),
        )
        .route(
            "/api/v1/projects/{project}/edge-credentials",
            get(credentials).post(create_credential),
        )
        .route(
            "/api/v1/projects/{project}/edge-credentials/{id}",
            delete(revoke_credential),
        )
        .route("/api/v1/projects/{project}/usage", get(usage))
        .route("/api/v1/orgs/{org}/audit", get(audit))
        .method_not_allowed_fallback(|| async {
            Problem {
                status: StatusCode::METHOD_NOT_ALLOWED,
                title: "Method Not Allowed",
                detail: "method not allowed".into(),
            }
        })
}
fn org_json(o: Org) -> Value {
    json!({"id":o.id,"slug":o.slug,"name":o.name,"created_at":o.created_at})
}
fn project_json(p: Project) -> Value {
    json!({"id":p.id,"org_id":p.org_id,"slug":p.slug,"name":p.name,"ch_project_id":p.ch_project_id,"created_at":p.created_at})
}
fn member_json(m: Member) -> Value {
    json!({"id":m.id,"org":m.org,"user_id":m.user_id,"email":m.email,"role":m.role.as_str()})
}
fn account_json(a: ServiceAccount) -> Value {
    json!({"id":a.id,"org":a.org,"name":a.name,"disabled":a.disabled})
}
fn key_json(k: SigningKey) -> Value {
    json!({"project_id":k.project_id,"kid":k.kid,"active":k.active,"created_at":k.created_at})
}
fn credential_json(c: EdgeCredential) -> Value {
    json!({"id":c.id,"project_id":c.project_id,"name":c.name,"created_at":c.created_at,"revoked_at":c.revoked_at})
}
async fn orgs(State(s): State<AppState>, Extension(p): Extension<Principal>) -> ApiResult {
    Ok(ok(json!(
        db(&s)
            .list_orgs(&p)
            .await?
            .into_iter()
            .map(org_json)
            .collect::<Vec<_>>()
    )))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Named {
    slug: String,
    name: String,
}
async fn create_org(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    input: Body<Named>,
) -> ApiResult {
    org_access(&p, p.org, Role::Owner, Scope::ProjectsWrite)?;
    if p.actor != Actor::Platform || p.project.is_some() {
        return Err(Problem::forbidden());
    }
    let n = body(input)?;
    Ok(created(org_json(
        db(&s).create_org(&n.slug, &n.name, &p.actor).await?,
    )))
}
async fn read_org(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
) -> ApiResult {
    let org = path(param)?;
    org_access(&p, org, Role::Viewer, Scope::ProjectsRead)?;
    Ok(ok(org_json(db(&s).read_org(org).await?)))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OrgUpdate {
    slug: Option<String>,
    name: Option<String>,
}
async fn update_org(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
    input: Body<OrgUpdate>,
) -> ApiResult {
    let org = path(param)?;
    org_access(&p, org, Role::Owner, Scope::ProjectsWrite)?;
    if p.project.is_some() {
        return Err(Problem::forbidden());
    }
    let n = body(input)?;
    Ok(ok(org_json(
        db(&s)
            .patch_org(
                org,
                OrgPatch {
                    slug: n.slug,
                    name: n.name,
                },
                &p.actor,
            )
            .await?,
    )))
}
async fn members(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
) -> ApiResult {
    let org = path(param)?;
    identity_access(&p, org, Scope::MembersWrite)?;
    Ok(ok(json!(
        db(&s)
            .list_members(org)
            .await?
            .into_iter()
            .map(member_json)
            .collect::<Vec<_>>()
    )))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberInput {
    user_id: String,
    email: String,
    role: String,
}
async fn add_member(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
    input: Body<MemberInput>,
) -> ApiResult {
    let org = path(param)?;
    identity_access(&p, org, Scope::MembersWrite)?;
    let n = body(input)?;
    let role = n.role.parse()?;
    if role == Role::Owner {
        require(&p, Role::Owner, Scope::MembersWrite, org)?;
    }
    Ok(created(member_json(
        db(&s)
            .add_member(org, &n.user_id, &n.email, role, &p.actor)
            .await?,
    )))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleInput {
    role: String,
}
async fn update_member(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, String)>,
    input: Body<RoleInput>,
) -> ApiResult {
    let (org, user) = path(param)?;
    identity_access(&p, org, Scope::MembersWrite)?;
    let role = body(input)?.role.parse()?;
    let m = db(&s).member_by_user_id(org, &user).await?;
    if m.role == Role::Owner || role == Role::Owner {
        require(&p, Role::Owner, Scope::MembersWrite, org)?;
    }
    db(&s).change_member_role(org, m.id, role, &p.actor).await?;
    Ok(empty())
}
async fn delete_member(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, String)>,
) -> ApiResult {
    let (org, user) = path(param)?;
    identity_access(&p, org, Scope::MembersWrite)?;
    let m = db(&s).member_by_user_id(org, &user).await?;
    if m.role == Role::Owner {
        require(&p, Role::Owner, Scope::MembersWrite, org)?;
    }
    db(&s).remove_member(org, m.id, &p.actor).await?;
    Ok(empty())
}
async fn accounts(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
) -> ApiResult {
    let org = path(param)?;
    identity_access(&p, org, Scope::MembersWrite)?;
    Ok(ok(json!(
        db(&s)
            .list_service_accounts(org)
            .await?
            .into_iter()
            .map(account_json)
            .collect::<Vec<_>>()
    )))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NameInput {
    name: String,
}
async fn create_account(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
    input: Body<NameInput>,
) -> ApiResult {
    let org = path(param)?;
    identity_access(&p, org, Scope::MembersWrite)?;
    Ok(created(account_json(
        db(&s)
            .create_service_account(org, &body(input)?.name, &p.actor)
            .await?,
    )))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DisabledInput {
    disabled: bool,
}
async fn disable_account(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, Uuid)>,
    input: Body<DisabledInput>,
) -> ApiResult {
    let (org, id) = path(param)?;
    identity_access(&p, org, Scope::MembersWrite)?;
    db(&s)
        .set_service_account_disabled(org, id, body(input)?.disabled, &p.actor)
        .await?;
    Ok(empty())
}
fn actor_json(a: &Actor) -> Value {
    json!({"type":a.kind(),"id":a.id()})
}
async fn tokens(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
) -> ApiResult {
    let org = path(param)?;
    org_access(&p, org, Role::Admin, Scope::TokensWrite)?;
    let rows=db(&s).list_api_tokens(org).await?.into_iter().filter(|t| p.project.is_none() || p.project==t.project).map(|t| json!({"id":t.id,"prefix":t.prefix,"org":t.org,"actor":actor_json(&t.actor),"project":t.project,"scopes":t.scopes.iter().map(|s|s.as_str()).collect::<Vec<_>>(),"min_role":t.min_role.as_str(),"expires_at":t.expires_at,"last_used_at":t.last_used_at,"revoked_at":t.revoked_at})).collect::<Vec<_>>();
    Ok(ok(json!(rows)))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ActorInput {
    r#type: String,
    id: String,
}
impl ActorInput {
    fn parse(self) -> Result<Actor, Problem> {
        match self.r#type.as_str() {
            "member" => Ok(Actor::Member(
                self.id
                    .parse()
                    .map_err(|_| Problem::bad_request("invalid actor id"))?,
            )),
            "service_account" => Ok(Actor::ServiceAccount(
                self.id
                    .parse()
                    .map_err(|_| Problem::bad_request("invalid actor id"))?,
            )),
            "platform" if self.id == "bootstrap" => Ok(Actor::Platform),
            _ => Err(Problem::bad_request("invalid actor")),
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenInput {
    actor: ActorInput,
    scopes: Vec<String>,
    project: Option<Uuid>,
    min_role: String,
    expires_at: Option<DateTime<Utc>>,
}
async fn create_token(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
    input: Body<TokenInput>,
) -> ApiResult {
    let org = path(param)?;
    org_access(&p, org, Role::Admin, Scope::TokensWrite)?;
    let n = body(input)?;
    if let Some(project) = n.project {
        let target = db(&s)
            .resolve_project(project, &p, Role::Admin, Scope::TokensWrite)
            .await?;
        if target.org_id != org {
            return Err(Problem::not_found());
        }
    }
    let actor = n.actor.parse()?;
    match &actor {
        Actor::Member(id) if !db(&s).list_members(org).await?.iter().any(|m| m.id == *id) => {
            return Err(Problem::not_found());
        }
        Actor::ServiceAccount(id)
            if !db(&s)
                .list_service_accounts(org)
                .await?
                .iter()
                .any(|a| a.id == *id) =>
        {
            return Err(Problem::not_found());
        }
        _ => {}
    }
    let t = db(&s)
        .issue_api_token(
            NewApiToken {
                org,
                actor,
                scopes: n
                    .scopes
                    .iter()
                    .map(|s| s.parse())
                    .collect::<turmeric_control::Result<_>>()?,
                project: n.project,
                min_role: n.min_role.parse()?,
                expires_at: n.expires_at,
            },
            &p,
        )
        .await?;
    Ok(created(
        json!({"id":t.id,"prefix":t.prefix,"plaintext":t.plaintext}),
    ))
}
async fn revoke_token(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, Uuid)>,
) -> ApiResult {
    let (org, id) = path(param)?;
    org_access(&p, org, Role::Admin, Scope::TokensWrite)?;
    if !db(&s)
        .list_api_tokens(org)
        .await?
        .iter()
        .any(|t| t.id == id && (p.project.is_none() || p.project == t.project))
    {
        return Err(Problem::not_found());
    }
    db(&s).revoke_api_token(org, id, &p.actor).await?;
    Ok(empty())
}
async fn projects(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
) -> ApiResult {
    let org = path(param)?;
    org_access(&p, org, Role::Viewer, Scope::ProjectsRead)?;
    Ok(ok(json!(
        db(&s)
            .list_projects(org, &p)
            .await?
            .into_iter()
            .map(project_json)
            .collect::<Vec<_>>()
    )))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectInput {
    slug: String,
    name: String,
    ch_project_id: String,
    #[serde(default)]
    origins: Vec<String>,
    #[serde(default)]
    settings: ProjectSettings,
}

/// Validates a test-account rule list before it is stored.
///
/// Structure and the rule/value caps run first, so a list that is already
/// refused never reaches the engine. Then each regex is probed with the
/// engine that will run it: Rust's engine is not ClickHouse's, so only the
/// shipped `match` can say a pattern compiles. A pattern it rejects is a 400
/// and is never stored. Any other engine failure refuses the write too: an
/// unverified pattern must not become a project-wide rule that fails every
/// later opted-in query.
async fn validate_test_accounts(
    clickhouse: &clickhouse::Client,
    filters: &[turmeric_query::PropertyFilter],
) -> Result<(), Problem> {
    turmeric_query::validate_test_account_filters(filters)
        .map_err(|error| Problem::bad_request(format!("test_account_filters {error}")))?;
    for filter in filters {
        if !matches!(
            filter.operator,
            turmeric_query::FilterOperator::Regex | turmeric_query::FilterOperator::NotRegex
        ) {
            continue;
        }
        for value in &filter.values {
            let turmeric_query::FilterValue::String(pattern) = value else {
                continue;
            };
            let probed = clickhouse
                .query("SELECT toUInt64(match('', ?))")
                .bind(pattern.as_str())
                .fetch_one::<u64>()
                .await;
            if let Err(error) = probed {
                let text = error.to_string();
                if text.contains("CANNOT_COMPILE_REGEXP") || text.contains("Code: 427") {
                    return Err(Problem::bad_request(format!(
                        "test_account_filters regex `{pattern}` is not supported by the query engine"
                    )));
                }
                tracing::error!(error = %text, "api: test-account regex probe failed");
                return Err(Problem::validation_unavailable());
            }
        }
    }
    Ok(())
}
async fn create_project(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
    input: Body<ProjectInput>,
) -> ApiResult {
    let org = path(param)?;
    org_access(&p, org, Role::Admin, Scope::ProjectsWrite)?;
    if p.project.is_some() {
        return Err(Problem::forbidden());
    }
    let n = body(input)?;
    validate_test_accounts(&s.clickhouse, &n.settings.test_account_filters).await?;
    let c = db(&s)
        .create_project(
            NewProject {
                org_id: org,
                slug: n.slug,
                name: n.name,
                ch_project_id: n.ch_project_id,
                origins: n.origins,
                settings: n.settings,
            },
            &p.actor,
        )
        .await?;
    Ok(created(
        json!({"project":project_json(c.project),"origins":c.origins,"settings":c.settings,"signing_key":key_json(c.signing_key)}),
    ))
}
async fn read_project(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
) -> ApiResult {
    let id = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Viewer, Scope::ProjectsRead)
        .await?;
    let c = db(&s).read_project(id).await?;
    Ok(ok(
        json!({"project":project_json(c.project),"origins":c.origins,"settings":c.settings,"signing_key":key_json(c.signing_key)}),
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectUpdate {
    slug: Option<String>,
    name: Option<String>,
    origins: Option<Vec<String>>,
    settings: Option<ProjectSettings>,
    remote_config: Option<Value>,
}
async fn update_project(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
    input: Body<ProjectUpdate>,
) -> ApiResult {
    let id = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    let n = body(input)?;
    if let Some(settings) = &n.settings {
        validate_test_accounts(&s.clickhouse, &settings.test_account_filters).await?;
    }
    db(&s)
        .patch_project(
            id,
            ProjectPatch {
                slug: n.slug,
                name: n.name,
                origins: n.origins,
                settings: n.settings,
                remote_config: n.remote_config,
            },
            &p.actor,
        )
        .await?;
    Ok(empty())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UsageQuery {
    from: String,
    to: String,
}
/// `GET /api/v1/projects/{database UUID}/usage?from&to`.
///
/// `from` is inclusive and `to` is exclusive, both UTC calendar dates
/// (`YYYY-MM-DD`). The range must be nonempty. Each returned day sums channel
/// counters from `usage_daily` and exact sessions from `usage_session_daily`.
/// Replay is `bytes_stored` (ciphertext plus assets first created by that
/// chunk). Days with neither channel usage nor sessions are omitted.
async fn usage(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
    search: Search<UsageQuery>,
) -> ApiResult {
    let id = path(param)?;
    let project = db(&s)
        .resolve_project(id, &p, Role::Viewer, Scope::MeteringRead)
        .await?;
    let q = query(search)?;
    let range = usage_range(&q.from, &q.to)?;
    // The project reader, never the deployment writer: spec §10 requires project
    // queries to run under the per-project credential and to fail closed when it
    // is absent. The reader role holds SELECT on the usage table and the session
    // view, and its row policies bound both to this project. Usage tables are
    // project-scoped, not a restricted surface, so this metering read uses the
    // no-policy project path even for a restricted subject.
    let reader = s.project_reader(&project.ch_project_id)?;
    let days = turmeric_store::usage::read_daily(reader.client(), &project.ch_project_id, range)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "api: usage query failed");
            Problem::internal()
        })?;
    Ok(ok(json!({
        "from": range.start.to_string(),
        "to": range.end.to_string(),
        "days": days.into_iter().map(|day| json!({
            "day": day.day.to_string(),
            "events": day.events,
            "network_records": day.network_records,
            "network_body_bytes": day.network_body_bytes,
            "errors": day.errors,
            "console_records": day.console_records,
            "vitals": day.vitals,
            "replay_bytes_stored": day.replay_bytes_stored,
            "sessions": day.sessions,
        })).collect::<Vec<_>>(),
    })))
}
fn usage_range(from: &str, to: &str) -> Result<turmeric_protocol::usage::DayRange, Problem> {
    let start = parse_usage_day("from", from)?;
    let end = parse_usage_day("to", to)?;
    if start >= end {
        return Err(Problem::bad_request("from must be before to"));
    }
    Ok(turmeric_protocol::usage::DayRange { start, end })
}
fn parse_usage_day(name: &str, raw: &str) -> Result<chrono::NaiveDate, Problem> {
    let invalid = || Problem::bad_request(format!("{name} must be a UTC date YYYY-MM-DD"));
    if raw.len() != 10
        || raw.as_bytes().get(4) != Some(&b'-')
        || raw.as_bytes().get(7) != Some(&b'-')
    {
        return Err(invalid());
    }
    chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d").map_err(|_| invalid())
}

async fn keys(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
) -> ApiResult {
    let id = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Viewer, Scope::ProjectsRead)
        .await?;
    Ok(ok(json!(
        db(&s)
            .signing_keys(id)
            .await?
            .into_iter()
            .map(key_json)
            .collect::<Vec<_>>()
    )))
}
async fn rotate(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
) -> ApiResult {
    let id = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    Ok(created(key_json(
        db(&s).rotate_signing_key(id, &p.actor).await?,
    )))
}
async fn revoke_key(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, String)>,
) -> ApiResult {
    let (id, kid) = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    db(&s).revoke_signing_key(id, &kid, &p.actor).await?;
    Ok(empty())
}
async fn credentials(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
) -> ApiResult {
    let id = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsRead)
        .await?;
    Ok(ok(json!(
        db(&s)
            .edge_credentials(id)
            .await?
            .into_iter()
            .map(credential_json)
            .collect::<Vec<_>>()
    )))
}
async fn create_credential(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
    input: Body<NameInput>,
) -> ApiResult {
    let id = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    let c = db(&s)
        .create_edge_credential(id, &body(input)?.name, &p.actor)
        .await?;
    Ok(created(
        json!({"credential":credential_json(c.credential),"secret":c.secret}),
    ))
}
async fn revoke_credential(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, Uuid)>,
) -> ApiResult {
    let (id, credential) = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    db(&s)
        .revoke_edge_credential(id, credential, &p.actor)
        .await?;
    Ok(empty())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuditQuery {
    project: Option<Uuid>,
    actor: Option<String>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
    format: Option<String>,
}
async fn audit(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
    search: Search<AuditQuery>,
) -> ApiResult {
    let org = path(param)?;
    org_access(&p, org, Role::Admin, Scope::AuditRead)?;
    let q = query(search)?;
    if let Some(project) = q.project {
        db(&s)
            .resolve_project(project, &p, Role::Admin, Scope::AuditRead)
            .await?
            .org_id
            .eq(&org)
            .then_some(())
            .ok_or_else(Problem::not_found)?;
    }
    let actor = q
        .actor
        .map(|a| {
            let (kind, id) = a
                .split_once(':')
                .ok_or_else(|| Problem::bad_request("actor must be type:id"))?;
            ActorInput {
                r#type: kind.into(),
                id: id.into(),
            }
            .parse()
        })
        .transpose()?;
    let rows = db(&s)
        .list_audit(&AuditFilter {
            org: Some(org),
            project: p.project.or(q.project),
            actor,
            since: q.since,
            until: q.until,
        })
        .await?;
    match q.format.as_deref() {
        Some("ocsf")=> { let mut bytes=Vec::new(); export_ocsf_jsonl(&rows,&mut bytes).map_err(|_|Problem::internal())?; Ok(([(axum::http::header::CONTENT_TYPE,"application/x-ndjson")],bytes).into_response()) },
        None | Some("json")=>Ok(ok(json!(rows.into_iter().map(|r|json!({"id":r.id,"at":r.at,"org":r.org,"project":r.project,"actor_type":r.actor_type,"actor_id":r.actor_id,"action":r.action,"resource_type":r.resource_type,"resource_id":r.resource_id,"details":r.details})).collect::<Vec<_>>()))),
        _=>Err(Problem::bad_request("format must be json or ocsf")),
    }
}
