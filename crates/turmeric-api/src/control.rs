//! Control resources. Authentication is shared with the read API; authorization
//! stays explicit at each resource boundary. Every resource follows the IaC
//! conventions in `crate::iac` (spec §11): strong ETags, `If-Match` on updates,
//! idempotent PUT by UUID or natural key, GET by ID for import, and the
//! `managed_by` ownership rule. No credential material is listed.
use crate::iac::{precondition, resource};
use crate::{AppState, Problem};
use axum::{
    Extension, Json, Router,
    body::Bytes,
    extract::{
        Path, Query, State,
        rejection::{JsonRejection, PathRejection, QueryRejection},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use turmeric_control::*;
use turmeric_protocol::present::present;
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
fn empty() -> Response {
    StatusCode::NO_CONTENT.into_response()
}
impl From<Error> for Problem {
    fn from(error: Error) -> Self {
        match error {
            Error::NotFound(_) => Self::not_found(),
            Error::Unauthorized => Self::forbidden(),
            Error::Invalid(detail) => Self::bad_request(detail),
            Error::Conflict(detail) => Self::new(StatusCode::CONFLICT, "Conflict", detail),
            Error::Unavailable | Error::AccessUnavailable(_) => Self::unavailable(),
            Error::LeaseLost => Self::new(
                StatusCode::CONFLICT,
                "Conflict",
                "the query lease is no longer held",
            ),
            Error::PreconditionFailed => Self::precondition_failed(),
            Error::PreconditionRequired => Self::precondition_required(),
            Error::ManagedBy(owner) => Self::managed_by(&owner),
            Error::Database(_) => Self::internal(),
        }
    }
}
fn org_access(p: &Principal, org: Uuid, role: Role, scope: Scope) -> Result<(), Problem> {
    if !p.has_org(org) {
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
/// Creating an org is a platform operation, whatever the scopes say.
fn platform_only(p: &Principal) -> Result<(), Problem> {
    if p.actor == Actor::Platform && p.project.is_none() {
        Ok(())
    } else {
        Err(Problem::forbidden())
    }
}

/// Resolves an `{org}` segment, which is an org UUID or its slug. A missing org
/// is `404`; authorization is the caller's next step.
async fn org_of(s: &AppState, raw: &str) -> Result<Org, Problem> {
    Ok(db(s).org_by_reference(&Reference::parse(raw)).await?)
}

/// An `{org}` segment for a tenant route, after the org-level role and scope.
async fn tenant_org(
    s: &AppState,
    p: &Principal,
    raw: &str,
    role: Role,
    scope: Scope,
) -> Result<Uuid, Problem> {
    let org = org_of(s, raw).await?;
    org_access(p, org.id, role, scope)?;
    Ok(org.id)
}

/// An `{org}` segment for an identity route (members, service accounts, tokens).
async fn identity_org(
    s: &AppState,
    p: &Principal,
    raw: &str,
    scope: Scope,
) -> Result<Uuid, Problem> {
    let org = org_of(s, raw).await?;
    identity_access(p, org.id, scope)?;
    Ok(org.id)
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .merge(crate::definitions::routes())
        .merge(crate::queries::routes())
        .merge(crate::erasures_http::routes())
        .route("/api/v1/orgs", get(orgs).post(create_org))
        .route(
            "/api/v1/orgs/{org}",
            get(read_org).put(put_org).patch(update_org),
        )
        .route("/api/v1/orgs/{org}/members", get(members).post(add_member))
        .route(
            "/api/v1/orgs/{org}/members/{member}",
            get(read_member)
                .put(put_member)
                .patch(update_member)
                .delete(delete_member),
        )
        .route(
            "/api/v1/orgs/{org}/service-accounts",
            get(accounts).post(create_account),
        )
        .route(
            "/api/v1/orgs/{org}/service-accounts/{account}",
            get(read_account).put(put_account).patch(disable_account),
        )
        .route(
            "/api/v1/orgs/{org}/api-tokens",
            get(tokens).post(create_token),
        )
        .route(
            "/api/v1/orgs/{org}/api-tokens/{id}",
            get(read_token).put(put_token).delete(revoke_token),
        )
        .route(
            "/api/v1/orgs/{org}/projects",
            get(projects).post(create_project),
        )
        .route(
            "/api/v1/orgs/{org}/projects/{project}",
            get(read_org_project).put(put_project),
        )
        .route(
            "/api/v1/projects/{project}",
            get(read_project).patch(update_project),
        )
        .route("/api/v1/projects/{project}/signing-keys", get(keys))
        .route(
            "/api/v1/projects/{project}/signing-keys/{kid}",
            get(read_key).put(put_key).patch(update_key),
        )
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
            get(read_credential)
                .put(put_credential)
                .delete(revoke_credential),
        )
        .route("/api/v1/projects/{project}/usage", get(usage))
        .route("/api/v1/orgs/{org}/audit", get(audit))
        .method_not_allowed_fallback(|| async {
            Problem::new(
                StatusCode::METHOD_NOT_ALLOWED,
                "Method Not Allowed",
                "method not allowed",
            )
        })
}

fn org_json(o: &Org) -> Value {
    json!({"id":o.id,"slug":o.slug,"name":o.name,"version":o.version,"managed_by":o.managed_by,"created_at":o.created_at})
}
fn project_json(p: &Project) -> Value {
    json!({"id":p.id,"org_id":p.org_id,"slug":p.slug,"name":p.name,"ch_project_id":p.ch_project_id,"version":p.version,"managed_by":p.managed_by,"created_at":p.created_at})
}
/// A project's full read: the project, its origins, settings and active key.
pub(crate) fn project_document(d: &ProjectDetails) -> Value {
    json!({"project":project_json(&d.project),"origins":d.origins,"settings":d.settings,"signing_key":key_json(&d.signing_key)})
}
fn member_json(m: &Member) -> Value {
    json!({"id":m.id,"org":m.org,"user_id":m.user_id,"email":m.email,"role":m.role.as_str(),"version":m.version,"managed_by":m.managed_by})
}
fn account_json(a: &ServiceAccount) -> Value {
    json!({"id":a.id,"org":a.org,"name":a.name,"disabled":a.disabled,"version":a.version,"managed_by":a.managed_by})
}
/// Token metadata. Never the hash or plaintext, and never the last-used time: that
/// changes on authentication without a version bump, so it would change the body
/// under an unchanged ETag.
fn token_json(t: &ApiTokenSummary) -> Value {
    json!({"id":t.id,"prefix":t.prefix,"org":t.org,"actor":actor_json(&t.actor),"project":t.project,"scopes":t.scopes.iter().map(|s| s.as_str()).collect::<Vec<_>>(),"min_role":t.min_role.as_str(),"expires_at":t.expires_at,"revoked_at":t.revoked_at,"version":t.version,"managed_by":t.managed_by})
}
fn key_json(k: &SigningKey) -> Value {
    json!({"project_id":k.project_id,"kid":k.kid,"active":k.active,"created_at":k.created_at,"version":k.version,"managed_by":k.managed_by})
}
fn credential_json(c: &EdgeCredential) -> Value {
    json!({"id":c.id,"project_id":c.project_id,"name":c.name,"created_at":c.created_at,"revoked_at":c.revoked_at,"version":c.version,"managed_by":c.managed_by})
}

async fn orgs(State(s): State<AppState>, Extension(p): Extension<Principal>) -> ApiResult {
    Ok(ok(json!(
        db(&s)
            .list_orgs(&p)
            .await?
            .iter()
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
    platform_only(&p)?;
    let n = body(input)?;
    let org = db(&s).create_org(&n.slug, &n.name, &p.actor).await?;
    Ok(resource(
        true,
        Some(format!("/api/v1/orgs/{}", org.id)),
        org.version,
        org_json(&org),
    ))
}
async fn read_org(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<String>,
) -> ApiResult {
    let org = org_of(&s, &path(param)?).await?;
    org_access(&p, org.id, Role::Viewer, Scope::ProjectsRead)?;
    Ok(resource(false, None, org.version, org_json(&org)))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OrgUpdate {
    slug: Option<String>,
    name: Option<String>,
    #[serde(default, deserialize_with = "present")]
    managed_by: Option<Option<String>>,
}
/// Partial update of an org. Needs `If-Match`.
async fn update_org(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<String>,
    headers: HeaderMap,
    input: Body<OrgUpdate>,
) -> ApiResult {
    let org = org_of(&s, &path(param)?).await?;
    org_access(&p, org.id, Role::Owner, Scope::ProjectsWrite)?;
    if p.project.is_some() {
        return Err(Problem::forbidden());
    }
    let n = body(input)?;
    let pre = precondition(&headers)?;
    let org = db(&s)
        .patch_org(
            org.id,
            OrgPatch {
                slug: n.slug,
                name: n.name,
                managed_by: n.managed_by,
            },
            &pre,
            &p.actor,
        )
        .await?;
    Ok(resource(false, None, org.version, org_json(&org)))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OrgPutInput {
    #[serde(default)]
    slug: Option<String>,
    name: String,
    #[serde(default, deserialize_with = "present")]
    managed_by: Option<Option<String>>,
}
/// Creates the org a slug or UUID names (platform only), or replaces it. Without
/// an existing org this is a creation; with one it needs `If-Match`.
async fn put_org(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<String>,
    headers: HeaderMap,
    input: Body<OrgPutInput>,
) -> ApiResult {
    let reference = Reference::parse(&path(param)?);
    // The org this caller is authorized for, checked before the write. The library locks the
    // org the path names and refuses a write to any other, and it keeps the path reference, so
    // the natural-key rename rule still sees how the org was reached.
    let authorized = match db(&s).org_by_reference(&reference).await {
        Ok(org) => {
            org_access(&p, org.id, Role::Owner, Scope::ProjectsWrite)?;
            if p.project.is_some() {
                return Err(Problem::forbidden());
            }
            Some(org.id)
        }
        Err(Error::NotFound(_)) => {
            org_access(&p, p.org, Role::Owner, Scope::ProjectsWrite)?;
            platform_only(&p)?;
            None
        }
        Err(error) => return Err(error.into()),
    };
    let n = body(input)?;
    let pre = precondition(&headers)?;
    let outcome = db(&s)
        .put_org(
            &reference,
            authorized,
            OrgPut {
                slug: n.slug,
                name: n.name,
                managed_by: n.managed_by,
            },
            &pre,
            &p.actor,
        )
        .await?;
    let created = outcome.created();
    let org = outcome.into_inner();
    Ok(resource(
        created,
        created.then(|| format!("/api/v1/orgs/{}", org.id)),
        org.version,
        org_json(&org),
    ))
}
async fn members(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<String>,
) -> ApiResult {
    let org = identity_org(&s, &p, &path(param)?, Scope::MembersWrite).await?;
    Ok(ok(json!(
        db(&s)
            .list_members(org)
            .await?
            .iter()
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
    param: Params<String>,
    input: Body<MemberInput>,
) -> ApiResult {
    let org = identity_org(&s, &p, &path(param)?, Scope::MembersWrite).await?;
    let n = body(input)?;
    let role: Role = n.role.parse()?;
    if role == Role::Owner {
        require(&p, Role::Owner, Scope::MembersWrite, org)?;
    }
    let member = db(&s)
        .add_member(org, &n.user_id, &n.email, role, &p.actor)
        .await?;
    Ok(resource(
        true,
        Some(format!("/api/v1/orgs/{org}/members/{}", member.id)),
        member.version,
        member_json(&member),
    ))
}
async fn read_member(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, String)>,
) -> ApiResult {
    let (org, member) = path(param)?;
    let org = identity_org(&s, &p, &org, Scope::MembersWrite).await?;
    let member = db(&s)
        .member_by_reference(org, &Reference::parse(&member))
        .await?;
    Ok(resource(false, None, member.version, member_json(&member)))
}
/// Whether the member a reference names is an owner; a missing one is not.
async fn is_owner(s: &AppState, org: Uuid, reference: &Reference) -> Result<bool, Problem> {
    match db(s).member_by_reference(org, reference).await {
        Ok(member) => Ok(member.role == Role::Owner),
        Err(Error::NotFound(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MemberPutInput {
    #[serde(default)]
    user_id: Option<String>,
    email: String,
    role: String,
    #[serde(default, deserialize_with = "present")]
    managed_by: Option<Option<String>>,
}
/// Creates the member a `user_id` or UUID names, or replaces it. Owner grants
/// and owner demotions need an owner.
async fn put_member(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, String)>,
    headers: HeaderMap,
    input: Body<MemberPutInput>,
) -> ApiResult {
    let (org, member) = path(param)?;
    let org = identity_org(&s, &p, &org, Scope::MembersWrite).await?;
    let n = body(input)?;
    let role: Role = n.role.parse()?;
    let reference = Reference::parse(&member);
    if role == Role::Owner || is_owner(&s, org, &reference).await? {
        require(&p, Role::Owner, Scope::MembersWrite, org)?;
    }
    let pre = precondition(&headers)?;
    // A target promoted to owner after the check above is refused under the write lock.
    let owner_only = !(p.role_for_org(org) == Some(Role::Owner) || p.actor == Actor::Platform);
    let actor = p.actor_for_org(org);
    let outcome = db(&s)
        .put_member(
            org,
            &reference,
            MemberPut {
                user_id: n.user_id,
                email: n.email,
                role,
                managed_by: n.managed_by,
            },
            &pre,
            owner_only,
            &actor,
        )
        .await?;
    let created = outcome.created();
    let member = outcome.into_inner();
    Ok(resource(
        created,
        created.then(|| format!("/api/v1/orgs/{org}/members/{}", member.id)),
        member.version,
        member_json(&member),
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleInput {
    role: String,
}
/// Changes one member's role. Needs `If-Match`.
async fn update_member(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, String)>,
    headers: HeaderMap,
    input: Body<RoleInput>,
) -> ApiResult {
    let (org, member) = path(param)?;
    let org = identity_org(&s, &p, &org, Scope::MembersWrite).await?;
    let role: Role = body(input)?.role.parse()?;
    let current = db(&s)
        .member_by_reference(org, &Reference::parse(&member))
        .await?;
    if current.role == Role::Owner || role == Role::Owner {
        require(&p, Role::Owner, Scope::MembersWrite, org)?;
    }
    let pre = precondition(&headers)?;
    let owner_only = !(p.role_for_org(org) == Some(Role::Owner) || p.actor == Actor::Platform);
    let actor = p.actor_for_org(org);
    db(&s)
        .change_member_role(org, current.id, role, &pre, owner_only, &actor)
        .await?;
    let member = db(&s)
        .member_by_reference(org, &Reference::by_id(current.id))
        .await?;
    Ok(resource(false, None, member.version, member_json(&member)))
}
/// Removes one member. Needs `If-Match`.
async fn delete_member(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, String)>,
    headers: HeaderMap,
) -> ApiResult {
    let (org, member) = path(param)?;
    let org = identity_org(&s, &p, &org, Scope::MembersWrite).await?;
    let current = db(&s)
        .member_by_reference(org, &Reference::parse(&member))
        .await?;
    if current.role == Role::Owner {
        require(&p, Role::Owner, Scope::MembersWrite, org)?;
    }
    let pre = precondition(&headers)?;
    let owner_only = !(p.role_for_org(org) == Some(Role::Owner) || p.actor == Actor::Platform);
    let actor = p.actor_for_org(org);
    db(&s)
        .remove_member(org, current.id, &pre, owner_only, &actor)
        .await?;
    Ok(empty())
}
async fn accounts(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<String>,
) -> ApiResult {
    let org = identity_org(&s, &p, &path(param)?, Scope::MembersWrite).await?;
    Ok(ok(json!(
        db(&s)
            .list_service_accounts(org)
            .await?
            .iter()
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
    param: Params<String>,
    input: Body<NameInput>,
) -> ApiResult {
    let org = identity_org(&s, &p, &path(param)?, Scope::MembersWrite).await?;
    let account = db(&s)
        .create_service_account(org, &body(input)?.name, &p.actor)
        .await?;
    Ok(resource(
        true,
        Some(format!(
            "/api/v1/orgs/{org}/service-accounts/{}",
            account.id
        )),
        account.version,
        account_json(&account),
    ))
}
async fn read_account(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, String)>,
) -> ApiResult {
    let (org, account) = path(param)?;
    let org = identity_org(&s, &p, &org, Scope::MembersWrite).await?;
    let account = db(&s)
        .service_account_by_reference(org, &Reference::parse(&account))
        .await?;
    Ok(resource(
        false,
        None,
        account.version,
        account_json(&account),
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AccountPutInput {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    disabled: bool,
    #[serde(default, deserialize_with = "present")]
    managed_by: Option<Option<String>>,
}
async fn put_account(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, String)>,
    headers: HeaderMap,
    input: Body<AccountPutInput>,
) -> ApiResult {
    let (org, account) = path(param)?;
    let org = identity_org(&s, &p, &org, Scope::MembersWrite).await?;
    let n = body(input)?;
    let reference = Reference::parse(&account);
    let pre = precondition(&headers)?;
    let outcome = db(&s)
        .put_service_account(
            org,
            &reference,
            ServiceAccountPut {
                name: n.name,
                disabled: n.disabled,
                managed_by: n.managed_by,
            },
            &pre,
            &p.actor,
        )
        .await?;
    let created = outcome.created();
    let account = outcome.into_inner();
    Ok(resource(
        created,
        created.then(|| format!("/api/v1/orgs/{org}/service-accounts/{}", account.id)),
        account.version,
        account_json(&account),
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DisabledInput {
    disabled: bool,
}
/// Disables or enables one service account. Needs `If-Match`.
async fn disable_account(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, String)>,
    headers: HeaderMap,
    input: Body<DisabledInput>,
) -> ApiResult {
    let (org, account) = path(param)?;
    let org = identity_org(&s, &p, &org, Scope::MembersWrite).await?;
    let current = db(&s)
        .service_account_by_reference(org, &Reference::parse(&account))
        .await?;
    let pre = precondition(&headers)?;
    let account = db(&s)
        .set_service_account_disabled(org, current.id, body(input)?.disabled, &pre, &p.actor)
        .await?;
    Ok(resource(
        false,
        None,
        account.version,
        account_json(&account),
    ))
}
fn actor_json(a: &Actor) -> Value {
    json!({"type":a.kind(),"id":a.id()})
}
async fn tokens(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<String>,
) -> ApiResult {
    let org = tenant_org(&s, &p, &path(param)?, Role::Admin, Scope::TokensWrite).await?;
    let rows = db(&s)
        .list_api_tokens(org)
        .await?
        .iter()
        .filter(|t| p.project.is_none() || p.project == t.project)
        .map(token_json)
        .collect::<Vec<_>>();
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

/// The actor a token names and the project it is pinned to must both belong to
/// the org. The principal must be allowed to administer that project.
async fn token_subject(
    s: &AppState,
    p: &Principal,
    org: Uuid,
    actor: ActorInput,
    project: Option<Uuid>,
) -> Result<Actor, Problem> {
    if let Some(project) = project {
        let target = db(s)
            .resolve_project(project, p, Role::Admin, Scope::TokensWrite)
            .await?;
        if target.org_id != org {
            return Err(Problem::not_found());
        }
    }
    let actor = actor.parse()?;
    match &actor {
        Actor::Member(id) if !db(s).list_members(org).await?.iter().any(|m| m.id == *id) => {
            return Err(Problem::not_found());
        }
        Actor::ServiceAccount(id)
            if !db(s)
                .list_service_accounts(org)
                .await?
                .iter()
                .any(|a| a.id == *id) =>
        {
            return Err(Problem::not_found());
        }
        _ => {}
    }
    Ok(actor)
}

/// A pinned token sees only its own project's token metadata.
fn hidden_by_pin(p: &Principal, token: &ApiTokenSummary) -> bool {
    p.project.is_some() && p.project != token.project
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
/// Issues a token. The plaintext appears in this response and nowhere else.
async fn create_token(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<String>,
    input: Body<TokenInput>,
) -> ApiResult {
    let org = tenant_org(&s, &p, &path(param)?, Role::Admin, Scope::TokensWrite).await?;
    let n = body(input)?;
    let actor = token_subject(&s, &p, org, n.actor, n.project).await?;
    let issued = db(&s)
        .issue_api_token(
            NewApiToken {
                org,
                actor,
                scopes: n
                    .scopes
                    .iter()
                    .map(|scope| scope.parse())
                    .collect::<turmeric_control::Result<_>>()?,
                project: n.project,
                min_role: n.min_role.parse()?,
                expires_at: n.expires_at,
            },
            &p,
        )
        .await?;
    let token = issued.summary;
    let mut value = token_json(&token);
    value["plaintext"] = json!(issued.plaintext);
    Ok(resource(
        true,
        Some(format!("/api/v1/orgs/{org}/api-tokens/{}", token.id)),
        token.version,
        value,
    ))
}
async fn read_token(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, Uuid)>,
) -> ApiResult {
    let (org, id) = path(param)?;
    let org = tenant_org(&s, &p, &org, Role::Admin, Scope::TokensWrite).await?;
    let token = db(&s).api_token(org, id).await?;
    if hidden_by_pin(&p, &token) {
        return Err(Problem::not_found());
    }
    Ok(resource(false, None, token.version, token_json(&token)))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenPutInput {
    actor: ActorInput,
    scopes: Vec<String>,
    project: Option<Uuid>,
    min_role: String,
    expires_at: Option<DateTime<Utc>>,
    #[serde(default, deserialize_with = "present")]
    managed_by: Option<Option<String>>,
}
/// Creates the token with this id, or confirms it. Only creation returns the
/// plaintext; a replay returns the same metadata and no secret. A token's
/// configuration is fixed, so only its owner tag can change.
async fn put_token(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, Uuid)>,
    headers: HeaderMap,
    input: Body<TokenPutInput>,
) -> ApiResult {
    let (raw_org, id) = path(param)?;
    let org = tenant_org(&s, &p, &raw_org, Role::Admin, Scope::TokensWrite).await?;
    match db(&s).api_token(org, id).await {
        Ok(existing) if hidden_by_pin(&p, &existing) => return Err(Problem::not_found()),
        Ok(_) | Err(Error::NotFound(_)) => {}
        Err(error) => return Err(error.into()),
    }
    let n = body(input)?;
    let actor = token_subject(&s, &p, org, n.actor, n.project).await?;
    let scopes = n
        .scopes
        .iter()
        .map(|scope| scope.parse())
        .collect::<turmeric_control::Result<Vec<Scope>>>()?;
    let pre = precondition(&headers)?;
    let outcome = db(&s)
        .put_api_token(
            id,
            NewApiToken {
                org,
                actor,
                scopes,
                project: n.project,
                min_role: n.min_role.parse()?,
                expires_at: n.expires_at,
            },
            n.managed_by,
            &pre,
            &p,
        )
        .await?;
    let created = outcome.written.created();
    let token = outcome.written.into_inner();
    let mut value = token_json(&token);
    if let Some(plaintext) = outcome.plaintext {
        value["plaintext"] = json!(plaintext);
    }
    Ok(resource(
        created,
        created.then(|| format!("/api/v1/orgs/{org}/api-tokens/{}", token.id)),
        token.version,
        value,
    ))
}
/// Revokes a token immediately. Needs `If-Match`; revoking a revoked token is a
/// no-op.
async fn revoke_token(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, Uuid)>,
    headers: HeaderMap,
) -> ApiResult {
    let (raw_org, id) = path(param)?;
    let org = tenant_org(&s, &p, &raw_org, Role::Admin, Scope::TokensWrite).await?;
    let token = db(&s).api_token(org, id).await?;
    if hidden_by_pin(&p, &token) {
        return Err(Problem::not_found());
    }
    let pre = precondition(&headers)?;
    db(&s).revoke_api_token(org, id, &pre, &p.actor).await?;
    Ok(empty())
}
async fn projects(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<String>,
) -> ApiResult {
    let org = tenant_org(&s, &p, &path(param)?, Role::Viewer, Scope::ProjectsRead).await?;
    Ok(ok(json!(
        db(&s)
            .list_projects(org, &p)
            .await?
            .iter()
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
    param: Params<String>,
    input: Body<ProjectInput>,
) -> ApiResult {
    let org = tenant_org(&s, &p, &path(param)?, Role::Admin, Scope::ProjectsWrite).await?;
    if p.project.is_some() {
        return Err(Problem::forbidden());
    }
    let n = body(input)?;
    validate_test_accounts(&s.clickhouse, &n.settings.test_account_filters).await?;
    let created = db(&s)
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
    let details = ProjectDetails {
        project: created.project,
        origins: created.origins,
        settings: created.settings,
        signing_key: created.signing_key,
    };
    Ok(resource(
        true,
        Some(format!("/api/v1/projects/{}", details.project.id)),
        details.project.version,
        project_document(&details),
    ))
}
/// One project addressed through its org, by UUID or slug.
async fn read_org_project(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, String)>,
) -> ApiResult {
    let (org, project) = path(param)?;
    let org = org_of(&s, &org).await?;
    let project = db(&s)
        .project_by_reference(org.id, &Reference::parse(&project))
        .await?;
    db(&s)
        .resolve_project(project.id, &p, Role::Viewer, Scope::ProjectsRead)
        .await?;
    let details = db(&s).read_project(project.id).await?;
    Ok(resource(
        false,
        None,
        details.project.version,
        project_document(&details),
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectPutInput {
    #[serde(default)]
    slug: Option<String>,
    name: String,
    #[serde(default)]
    ch_project_id: Option<String>,
    #[serde(default)]
    origins: Vec<String>,
    #[serde(default)]
    settings: Option<ProjectSettings>,
    #[serde(default, deserialize_with = "present")]
    managed_by: Option<Option<String>>,
}
/// Creates the project a slug or UUID names within the org, or replaces its
/// document. Settings omitted from the body take their defaults.
async fn put_project(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(String, String)>,
    headers: HeaderMap,
    input: Body<ProjectPutInput>,
) -> ApiResult {
    let (org, project) = path(param)?;
    let org = tenant_org(&s, &p, &org, Role::Admin, Scope::ProjectsWrite).await?;
    if p.project.is_some() {
        return Err(Problem::forbidden());
    }
    let n = body(input)?;
    let settings = n.settings.unwrap_or_default();
    validate_test_accounts(&s.clickhouse, &settings.test_account_filters).await?;
    let pre = precondition(&headers)?;
    let outcome = db(&s)
        .put_project(
            org,
            &Reference::parse(&project),
            ProjectPut {
                slug: n.slug,
                name: n.name,
                ch_project_id: n.ch_project_id,
                origins: n.origins,
                settings,
                managed_by: n.managed_by,
            },
            &pre,
            &p.actor,
        )
        .await?;
    let created = outcome.created();
    let details = outcome.into_inner();
    Ok(resource(
        created,
        created.then(|| format!("/api/v1/projects/{}", details.project.id)),
        details.project.version,
        project_document(&details),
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
    let details = db(&s).read_project(id).await?;
    Ok(resource(
        false,
        None,
        details.project.version,
        project_document(&details),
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
    #[serde(default, deserialize_with = "present")]
    managed_by: Option<Option<String>>,
}
/// Partial update of a project. Needs `If-Match`.
async fn update_project(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
    headers: HeaderMap,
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
    let pre = precondition(&headers)?;
    let details = db(&s)
        .patch_project(
            id,
            ProjectPatch {
                slug: n.slug,
                name: n.name,
                origins: n.origins,
                settings: n.settings,
                remote_config: n.remote_config,
                managed_by: n.managed_by,
            },
            &pre,
            &p.actor,
        )
        .await?;
    Ok(resource(
        false,
        None,
        details.project.version,
        project_document(&details),
    ))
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
pub(crate) async fn query_project_usage(
    s: &AppState,
    p: &Principal,
    project_id: Uuid,
    from: &str,
    to: &str,
) -> Result<Value, Problem> {
    let project = db(s)
        .resolve_project(project_id, p, Role::Viewer, Scope::MeteringRead)
        .await?;
    let range = usage_range(from, to)?;
    let reader = s.project_reader(&project.ch_project_id)?;
    let days = turmeric_store::usage::read_daily(reader.client(), &project.ch_project_id, range)
        .await
        .map_err(|err| {
            tracing::error!(error = %err, "api: usage query failed");
            Problem::internal()
        })?;
    Ok(json!({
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
    }))
}

pub(crate) async fn query_audit(
    s: &AppState,
    p: &Principal,
    org_ref: &str,
    project: Option<Uuid>,
    since: Option<DateTime<Utc>>,
    until: Option<DateTime<Utc>>,
    limit: usize,
) -> Result<Value, Problem> {
    let org = tenant_org(s, p, org_ref, Role::Admin, Scope::AuditRead).await?;
    if let Some(project_id) = project {
        db(s)
            .resolve_project(project_id, p, Role::Admin, Scope::AuditRead)
            .await?
            .org_id
            .eq(&org)
            .then_some(())
            .ok_or_else(Problem::not_found)?;
    }
    let rows = db(s)
        .list_audit(&AuditFilter {
            org: Some(org),
            project: p.project.or(project),
            actor: None,
            since,
            until,
        })
        .await?;
    let items: Vec<Value> = rows
        .into_iter()
        .take(limit.clamp(1, 500))
        .map(|r| {
            json!({
                "id": r.id,
                "at": r.at,
                "org": r.org,
                "project": r.project,
                "actor_type": r.actor_type,
                "actor_id": r.actor_id,
                "action": r.action,
                "resource_type": r.resource_type,
                "resource_id": r.resource_id,
                "details": r.details,
            })
        })
        .collect();
    Ok(json!({ "org_id": org, "audit": items }))
}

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
            .iter()
            .map(key_json)
            .collect::<Vec<_>>()
    )))
}
async fn read_key(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, String)>,
) -> ApiResult {
    let (id, kid) = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Viewer, Scope::ProjectsRead)
        .await?;
    let key = db(&s).signing_key(id, &kid).await?;
    Ok(resource(false, None, key.version, key_json(&key)))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct KeyUpdate {
    #[serde(default, deserialize_with = "present")]
    managed_by: Option<Option<String>>,
}
/// Sets or releases a signing key's owner. Needs `If-Match`.
async fn update_key(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, String)>,
    headers: HeaderMap,
    input: Body<KeyUpdate>,
) -> ApiResult {
    let (id, kid) = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    let n = body(input)?;
    let pre = precondition(&headers)?;
    let key = db(&s)
        .update_signing_key(id, &kid, n.managed_by, &pre, &p.actor)
        .await?;
    Ok(resource(false, None, key.version, key_json(&key)))
}

async fn put_key(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, String)>,
    headers: HeaderMap,
    input: Body<KeyUpdate>,
) -> ApiResult {
    let (id, kid) = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    let n = body(input)?;
    let pre = precondition(&headers)?;
    let outcome = db(&s)
        .put_signing_key(id, &kid, n.managed_by, &pre, &p.actor)
        .await?;
    let created = outcome.created();
    let key = outcome.into_inner();
    Ok(resource(
        created,
        created.then(|| format!("/api/v1/projects/{id}/signing-keys/{kid}")),
        key.version,
        key_json(&key),
    ))
}
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RotateInput {
    #[serde(default)]
    managed_by: Option<String>,
}
/// The rotation body is optional. Absent, empty or `null` means no owner claim.
fn rotate_input(bytes: &[u8]) -> Result<RotateInput, Problem> {
    let bytes = bytes.trim_ascii();
    if bytes.is_empty() || bytes == b"null" {
        return Ok(RotateInput::default());
    }
    serde_json::from_slice(bytes).map_err(|error| Problem::bad_request(error.to_string()))
}
/// Rotates the active signing key. The new key may be claimed for an owner.
async fn rotate(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<Uuid>,
    headers: HeaderMap,
    raw: Bytes,
) -> ApiResult {
    let id = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    let request = rotate_input(&raw)?;
    let pre = precondition(&headers)?;
    let key = db(&s)
        .rotate_signing_key(id, request.managed_by, &pre, &p.actor)
        .await?;
    Ok(resource(
        true,
        Some(format!("/api/v1/projects/{id}/signing-keys/{}", key.kid)),
        key.version,
        key_json(&key),
    ))
}
async fn revoke_key(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, String)>,
    headers: HeaderMap,
) -> ApiResult {
    let (id, kid) = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    let pre = precondition(&headers)?;
    db(&s).revoke_signing_key(id, &kid, &pre, &p.actor).await?;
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
            .iter()
            .map(credential_json)
            .collect::<Vec<_>>()
    )))
}
/// Creates a credential. The secret appears in this response and nowhere else.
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
    let created = db(&s)
        .create_edge_credential(id, &body(input)?.name, &p.actor)
        .await?;
    let mut value = credential_json(&created.credential);
    value["secret"] = json!(created.secret);
    Ok(resource(
        true,
        Some(format!(
            "/api/v1/projects/{id}/edge-credentials/{}",
            created.credential.id
        )),
        created.credential.version,
        value,
    ))
}
async fn read_credential(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, Uuid)>,
) -> ApiResult {
    let (id, credential) = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsRead)
        .await?;
    let credential = db(&s).edge_credential(id, credential).await?;
    Ok(resource(
        false,
        None,
        credential.version,
        credential_json(&credential),
    ))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CredentialPutInput {
    name: String,
    #[serde(default, deserialize_with = "present")]
    managed_by: Option<Option<String>>,
}
/// Creates the credential with this UUID, or updates it. Only creation returns
/// the secret.
async fn put_credential(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, Uuid)>,
    headers: HeaderMap,
    input: Body<CredentialPutInput>,
) -> ApiResult {
    let (id, credential) = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    let n = body(input)?;
    let pre = precondition(&headers)?;
    let outcome = db(&s)
        .put_edge_credential(
            id,
            credential,
            EdgeCredentialPut {
                name: n.name,
                managed_by: n.managed_by,
            },
            &pre,
            &p.actor,
        )
        .await?;
    let created = outcome.written.created();
    let credential = outcome.written.into_inner();
    let mut value = credential_json(&credential);
    if let Some(secret) = outcome.secret {
        value["secret"] = json!(secret);
    }
    Ok(resource(
        created,
        created.then(|| format!("/api/v1/projects/{id}/edge-credentials/{}", credential.id)),
        credential.version,
        value,
    ))
}
/// Revokes a credential immediately. Needs `If-Match`; revoking a revoked
/// credential is a no-op.
async fn revoke_credential(
    State(s): State<AppState>,
    Extension(p): Extension<Principal>,
    param: Params<(Uuid, Uuid)>,
    headers: HeaderMap,
) -> ApiResult {
    let (id, credential) = path(param)?;
    db(&s)
        .resolve_project(id, &p, Role::Admin, Scope::ProjectsWrite)
        .await?;
    let pre = precondition(&headers)?;
    db(&s)
        .revoke_edge_credential(id, credential, &pre, &p.actor)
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
    param: Params<String>,
    search: Search<AuditQuery>,
) -> ApiResult {
    let org = tenant_org(&s, &p, &path(param)?, Role::Admin, Scope::AuditRead).await?;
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
        Some("ocsf") => {
            let mut bytes = Vec::new();
            export_ocsf_jsonl(&rows, &mut bytes).map_err(|_| Problem::internal())?;
            Ok((
                [(axum::http::header::CONTENT_TYPE, "application/x-ndjson")],
                bytes,
            )
                .into_response())
        }
        None | Some("json") => Ok(ok(json!(
            rows.into_iter()
                .map(|r| json!({"id":r.id,"at":r.at,"org":r.org,"project":r.project,"actor_type":r.actor_type,"actor_id":r.actor_id,"action":r.action,"resource_type":r.resource_type,"resource_id":r.resource_id,"details":r.details}))
                .collect::<Vec<_>>()
        ))),
        _ => Err(Problem::bad_request("format must be json or ocsf")),
    }
}
