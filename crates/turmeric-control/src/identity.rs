//! Identity, scoped credentials and secret-free transactional auditing.

use std::fmt;
use std::io::Write;
use std::str::FromStr;

use chrono::{DateTime, SubsecRound, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row as _, Transaction};
use subtle::ConstantTimeEq;
use uuid::Uuid;

use turmeric_query::AccessSubject;

use crate::iac::{
    check_absent, check_etag, check_owner, create_key, etag_tag, natural_key, update_natural,
    validate_natural_key, validate_owner,
};
use crate::{
    Control, DefinitionKind, Error, OwnerUpdate, Precondition, Reference, Result, Written, conflict,
};

/// Organisation roles, ordered viewer < member < admin < owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Role {
    Viewer,
    Member,
    Admin,
    Owner,
}

impl Role {
    /// The value stored in Postgres.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Viewer => "viewer",
            Self::Member => "member",
            Self::Admin => "admin",
            Self::Owner => "owner",
        }
    }
}

impl FromStr for Role {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "viewer" => Ok(Self::Viewer),
            "member" => Ok(Self::Member),
            "admin" => Ok(Self::Admin),
            "owner" => Ok(Self::Owner),
            _ => Err(Error::Invalid(format!("unknown role {value:?}"))),
        }
    }
}

/// The closed scope vocabulary of an API token.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scope {
    ProjectsRead,
    ProjectsWrite,
    EventsRead,
    ReplayRead,
    ReplayShred,
    SourcemapsWrite,
    MembersWrite,
    TokensWrite,
    AuditRead,
    MeteringRead,
    DefinitionRead,
    DefinitionWrite,
    QueryRead,
    QueryWrite,
    ErasureWrite,
    /// Raw SQL against the project's ClickHouse reader (spec §11). Not a write.
    SqlRead,
}

impl Scope {
    /// Every scope, in contract order.
    pub const ALL: [Self; 16] = [
        Self::ProjectsRead,
        Self::ProjectsWrite,
        Self::EventsRead,
        Self::ReplayRead,
        Self::ReplayShred,
        Self::SourcemapsWrite,
        Self::MembersWrite,
        Self::TokensWrite,
        Self::AuditRead,
        Self::MeteringRead,
        Self::DefinitionRead,
        Self::DefinitionWrite,
        Self::QueryRead,
        Self::QueryWrite,
        Self::ErasureWrite,
        Self::SqlRead,
    ];

    /// The value stored in Postgres.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ProjectsRead => "projects:read",
            Self::ProjectsWrite => "projects:write",
            Self::EventsRead => "events:read",
            Self::ReplayRead => "replay:read",
            Self::ReplayShred => "replay:shred",
            Self::SourcemapsWrite => "sourcemaps:write",
            Self::MembersWrite => "members:write",
            Self::TokensWrite => "tokens:write",
            Self::AuditRead => "audit:read",
            Self::MeteringRead => "metering:read",
            Self::DefinitionRead => "definition:read",
            Self::DefinitionWrite => "definition:write",
            Self::QueryRead => "query:read",
            Self::QueryWrite => "query:write",
            Self::ErasureWrite => "erasure:write",
            Self::SqlRead => "sql:read",
        }
    }

    /// Scopes that mutate state; a viewer may never hold them.
    pub fn is_write(self) -> bool {
        matches!(
            self,
            Self::ProjectsWrite
                | Self::ReplayShred
                | Self::SourcemapsWrite
                | Self::MembersWrite
                | Self::TokensWrite
                | Self::DefinitionWrite
                | Self::QueryWrite
                | Self::ErasureWrite
        )
    }
}

impl FromStr for Scope {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::ALL
            .into_iter()
            .find(|scope| scope.as_str() == value)
            .ok_or_else(|| Error::Invalid(format!("unknown scope {value:?}")))
    }
}

/// Who a token acts as.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Actor {
    /// A member row, which also supplies the live role.
    Member(Uuid),
    /// A service account; its tokens cap at member.
    ServiceAccount(Uuid),
    /// An external authenticated workload (e.g. a Daimyo agent or Meridian
    /// discovery client) verified via OIDC/JWKS. Carries no DB access-policy
    /// binding and never bypasses org isolation.
    Workload(String),
    /// The operator bootstrap, which has no member row.
    Platform,
}

impl Actor {
    /// The `audit_log.actor_type` value.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Member(_) => "member",
            Self::ServiceAccount(_) => "service_account",
            Self::Workload(_) => "workload",
            Self::Platform => "platform",
        }
    }

    /// The `audit_log.actor_id` value.
    pub fn id(&self) -> String {
        match self {
            Self::Member(id) | Self::ServiceAccount(id) => id.to_string(),
            Self::Workload(subject) => subject.clone(),
            Self::Platform => "bootstrap".to_owned(),
        }
    }

    /// The member row or service account an access policy can bind to.
    /// `Platform` and `Workload` have neither, so they cannot carry an assignment.
    pub fn access_subject(&self) -> Option<AccessSubject> {
        match self {
            Self::Member(id) => Some(AccessSubject::Member(*id)),
            Self::ServiceAccount(id) => Some(AccessSubject::ServiceAccount(*id)),
            Self::Workload(_) | Self::Platform => None,
        }
    }
}

/// An org-scoped authorization grant carried by a multi-org JWT principal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrgGrant {
    pub org_id: Uuid,
    pub actor: Actor,
    pub role: Role,
    pub scopes: Vec<Scope>,
}

#[derive(Clone, Debug)]
pub struct Principal {
    pub org: Uuid,
    pub actor: Actor,
    /// The current member role, already capped by the token's `min_role`.
    pub role: Role,
    pub scopes: Vec<Scope>,
    /// `None` means the token reaches every project in the org.
    pub project: Option<Uuid>,
    /// Multi-org grants for OIDC/workload Bearer JWTs. `None` for legacy
    /// single-org DB API tokens and browser OIDC cookies.
    pub org_grants: Option<Vec<OrgGrant>>,
    /// True only for Meridian's `meridian-exchange` service account discovery
    /// token: allowed on MCP `initialize`/`ping`/`tools/list`, denied (`403`)
    /// on all `tools/call` and REST routes.
    pub catalog_only: bool,
    /// Verified JWT `sub` claim, when authenticated via Bearer JWT.
    pub jwt_subject: Option<String>,
    /// Verified JWT `azp` / `client_id` claim, when authenticated via Bearer JWT.
    pub client_id: Option<String>,
    /// Root `sub` of an RFC 8693 `act` chain (the human an agent acts for).
    pub on_behalf_of: Option<String>,
}

impl Principal {
    /// Constructs a legacy single-org principal (DB API token or OIDC cookie).
    pub fn single_org(
        org: Uuid,
        actor: Actor,
        role: Role,
        scopes: Vec<Scope>,
        project: Option<Uuid>,
    ) -> Self {
        Self {
            org,
            actor,
            role,
            scopes,
            project,
            org_grants: None,
            catalog_only: false,
            jwt_subject: None,
            client_id: None,
            on_behalf_of: None,
        }
    }

    /// Returns a single-org view of this principal for `org_id`, resolving the
    /// matching `OrgGrant` when multi-org JWT grants are present.
    pub fn for_org(&self, org_id: Uuid) -> Option<Principal> {
        if self.catalog_only {
            return None;
        }
        if let Some(grants) = &self.org_grants {
            let grant = grants.iter().find(|g| g.org_id == org_id)?;
            return Some(Principal {
                org: grant.org_id,
                actor: grant.actor.clone(),
                role: grant.role,
                scopes: grant.scopes.clone(),
                project: self.project,
                org_grants: None,
                catalog_only: false,
                jwt_subject: self.jwt_subject.clone(),
                client_id: self.client_id.clone(),
                on_behalf_of: self.on_behalf_of.clone(),
            });
        }
        if self.org == org_id || self.actor == Actor::Platform {
            Some(self.clone())
        } else {
            None
        }
    }

    /// Whether this principal can reach `org_id` at all.
    pub fn has_org(&self, org_id: Uuid) -> bool {
        self.for_org(org_id).is_some()
    }

    /// The actor to record on audit rows for `org_id`.
    pub fn actor_for_org(&self, org_id: Uuid) -> Actor {
        self.for_org(org_id)
            .map(|p| p.actor)
            .unwrap_or_else(|| self.actor.clone())
    }

    /// The effective role in `org_id`, if any.
    pub fn role_for_org(&self, org_id: Uuid) -> Option<Role> {
        self.for_org(org_id).map(|p| p.role)
    }
}

/// The single org-level authorization check routes call. Cross-org access,
/// missing scopes, insufficient roles and viewer writes are all denied.
pub fn require(principal: &Principal, min_role: Role, scope: Scope, org: Uuid) -> Result<()> {
    if principal.catalog_only {
        return Err(Error::Unauthorized);
    }
    if let Some(grants) = &principal.org_grants {
        let Some(grant) = grants.iter().find(|g| g.org_id == org) else {
            return Err(Error::Unauthorized);
        };
        let role = match grant.actor {
            Actor::ServiceAccount(_) => grant.role.min(Role::Member),
            _ => grant.role,
        };
        let allowed = role >= min_role
            && grant.scopes.contains(&scope)
            && !(scope.is_write() && role == Role::Viewer);
        return if allowed {
            Ok(())
        } else {
            Err(Error::Unauthorized)
        };
    }
    let role = match principal.actor {
        Actor::ServiceAccount(_) => principal.role.min(Role::Member),
        _ => principal.role,
    };
    let allowed = (principal.org == org || principal.actor == Actor::Platform)
        && role >= min_role
        && principal.scopes.contains(&scope)
        && !(scope.is_write() && role == Role::Viewer);
    if allowed {
        Ok(())
    } else {
        Err(Error::Unauthorized)
    }
}

/// Project-level half of the check: a token pinned to a project reaches only it.
pub fn require_project(principal: &Principal, project: Uuid) -> Result<()> {
    match principal.project {
        Some(pinned) if pinned != project => Err(Error::Unauthorized),
        _ => Ok(()),
    }
}

#[derive(Debug, Clone)]
pub struct Member {
    pub id: Uuid,
    pub org: Uuid,
    pub user_id: String,
    pub email: String,
    pub role: Role,
    /// The strong ETag source.
    pub version: i64,
    pub managed_by: Option<String>,
}

/// A PUT replaces a member's document. `user_id` is the natural key; it is
/// required to create and, when present, must equal the path reference.
#[derive(Debug)]
pub struct MemberPut {
    pub user_id: Option<String>,
    pub email: String,
    pub role: Role,
    pub managed_by: OwnerUpdate,
}

#[derive(Debug, Clone)]
pub struct ServiceAccount {
    pub id: Uuid,
    pub org: Uuid,
    pub name: String,
    pub disabled: bool,
    /// The strong ETag source.
    pub version: i64,
    pub managed_by: Option<String>,
}

/// A PUT replaces a service account's document. `name` is the natural key.
#[derive(Debug)]
pub struct ServiceAccountPut {
    pub name: Option<String>,
    pub disabled: bool,
    pub managed_by: OwnerUpdate,
}

#[derive(Debug)]
pub struct NewApiToken {
    pub org: Uuid,
    pub actor: Actor,
    pub scopes: Vec<Scope>,
    /// `None` scopes the token to the whole org.
    pub project: Option<Uuid>,
    /// The requested privilege ceiling, independent of the granted scopes.
    pub min_role: Role,
    pub expires_at: Option<DateTime<Utc>>,
}

/// The only time the plaintext exists; it is never stored or logged.
pub struct CreatedApiToken {
    pub id: Uuid,
    pub prefix: String,
    pub plaintext: String,
    /// The stored summary, built in the creating transaction so no read can fail
    /// after the commit and lose the only plaintext.
    pub summary: ApiTokenSummary,
}

impl fmt::Debug for CreatedApiToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreatedApiToken")
            .field("id", &self.id)
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

/// The result of a token PUT. The plaintext is present only when this request
/// created the token, so an identical replay returns no secret.
pub struct ApiTokenWrite {
    pub written: Written<ApiTokenSummary>,
    pub plaintext: Option<String>,
}

impl fmt::Debug for ApiTokenWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiTokenWrite")
            .field("written", &self.written)
            .field("plaintext", &self.plaintext.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// What listings and reads show: never the hash, never the plaintext.
#[derive(Debug, Clone)]
pub struct ApiTokenSummary {
    pub id: Uuid,
    pub prefix: String,
    pub org: Uuid,
    pub actor: Actor,
    pub project: Option<Uuid>,
    pub scopes: Vec<Scope>,
    pub min_role: Role,
    pub expires_at: Option<DateTime<Utc>>,
    /// Operational telemetry, changed by authentication with no version bump. It is
    /// kept for operators and is never part of an HTTP representation.
    pub last_used_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
    /// The strong ETag source.
    pub version: i64,
    pub managed_by: Option<String>,
}

/// A closed vocabulary of audit details, so no secret value can reach
/// `audit_log.details`.
#[derive(Clone, Debug)]
pub enum AuditDetails {
    MemberAdded {
        role: Role,
    },
    MemberRemoved,
    MemberRoleChanged {
        role: Role,
    },
    MemberUpdated,
    ServiceAccountCreated,
    ServiceAccountDisabled {
        disabled: bool,
    },
    ServiceAccountUpdated,
    TokenCreated,
    TokenRevoked,
    TokenUpdated,
    OrgCreated,
    OrgUpdated,
    ProjectCreated {
        timezone: String,
        test_account_filters: usize,
    },
    ProjectUpdated {
        timezone: Option<String>,
        test_account_filters: Option<usize>,
    },
    SigningKeyAdded,
    SigningKeyRotated,
    SigningKeyRevoked,
    SigningKeyUpdated,
    EdgeCredentialCreated,
    EdgeCredentialRevoked,
    EdgeCredentialUpdated,
    ReplayShredded,
    SourcemapStored,
    SourcemapDeleted,
    DefinitionStored {
        kind: DefinitionKind,
        version: i64,
    },
    DefinitionDeleted {
        kind: DefinitionKind,
        version: i64,
    },
    AccessPolicyCreated {
        version: i64,
    },
    AccessPolicyUpdated {
        version: i64,
    },
    AccessPolicyDeleted {
        version: i64,
    },
    AccessPolicyAssigned {
        policy: Uuid,
        subject: AccessSubject,
    },
    AccessPolicyUnassigned {
        policy: Uuid,
        subject: AccessSubject,
    },
    ErasureRequested {
        subject_kind: &'static str,
    },
}
impl AuditDetails {
    fn action(&self) -> &'static str {
        match self {
            Self::MemberAdded { .. } => "member.add",
            Self::MemberRemoved => "member.remove",
            Self::MemberRoleChanged { .. } => "member.role",
            Self::MemberUpdated => "member.update",
            Self::ServiceAccountCreated => "service_account.create",
            Self::ServiceAccountDisabled { .. } => "service_account.disable",
            Self::ServiceAccountUpdated => "service_account.update",
            Self::TokenCreated => "token.create",
            Self::TokenRevoked => "token.revoke",
            Self::TokenUpdated => "token.update",
            Self::OrgCreated => "org.create",
            Self::OrgUpdated => "org.update",
            Self::ProjectCreated { .. } => "project.create",
            Self::ProjectUpdated { .. } => "project.update",
            Self::SigningKeyAdded => "signing_key.add",
            Self::SigningKeyRotated => "signing_key.rotate",
            Self::SigningKeyRevoked => "signing_key.revoke",
            Self::SigningKeyUpdated => "signing_key.update",
            Self::EdgeCredentialCreated => "edge_credential.create",
            Self::EdgeCredentialRevoked => "edge_credential.revoke",
            Self::EdgeCredentialUpdated => "edge_credential.update",
            Self::ReplayShredded => "replay.shred",
            Self::SourcemapStored => "sourcemap.put",
            Self::SourcemapDeleted => "sourcemap.delete",
            Self::DefinitionStored { .. } => "definition.put",
            Self::DefinitionDeleted { .. } => "definition.delete",
            Self::AccessPolicyCreated { .. } => "access_policy.create",
            Self::AccessPolicyUpdated { .. } => "access_policy.update",
            Self::AccessPolicyDeleted { .. } => "access_policy.delete",
            Self::AccessPolicyAssigned { .. } => "access_policy.assign",
            Self::AccessPolicyUnassigned { .. } => "access_policy.unassign",
            Self::ErasureRequested { .. } => "erasure.request",
        }
    }
    fn resource_type(&self) -> &'static str {
        match self {
            Self::MemberAdded { .. }
            | Self::MemberRemoved
            | Self::MemberRoleChanged { .. }
            | Self::MemberUpdated => "member",
            Self::ServiceAccountCreated
            | Self::ServiceAccountDisabled { .. }
            | Self::ServiceAccountUpdated => "service_account",
            Self::TokenCreated | Self::TokenRevoked | Self::TokenUpdated => "api_token",
            Self::OrgCreated | Self::OrgUpdated => "org",
            Self::ProjectCreated { .. } | Self::ProjectUpdated { .. } => "project",
            Self::SigningKeyAdded
            | Self::SigningKeyRotated
            | Self::SigningKeyRevoked
            | Self::SigningKeyUpdated => "signing_key",
            Self::EdgeCredentialCreated
            | Self::EdgeCredentialRevoked
            | Self::EdgeCredentialUpdated => "edge_credential",
            Self::ReplayShredded => "replay",
            Self::SourcemapStored | Self::SourcemapDeleted => "sourcemap",
            Self::DefinitionStored { .. } | Self::DefinitionDeleted { .. } => "definition",
            Self::AccessPolicyCreated { .. }
            | Self::AccessPolicyUpdated { .. }
            | Self::AccessPolicyDeleted { .. } => "access_policy",
            Self::AccessPolicyAssigned { .. } | Self::AccessPolicyUnassigned { .. } => {
                "access_policy_binding"
            }
            Self::ErasureRequested { .. } => "erasure",
        }
    }
    fn json(&self) -> Value {
        match self {
            Self::MemberAdded { role } | Self::MemberRoleChanged { role } => {
                json!({ "role": role.as_str() })
            }
            Self::ServiceAccountDisabled { disabled } => json!({ "disabled": disabled }),
            Self::ProjectCreated {
                timezone,
                test_account_filters,
            } => json!({
                "timezone": timezone,
                "test_account_filters": test_account_filters,
            }),
            Self::ProjectUpdated {
                timezone,
                test_account_filters,
            } => {
                let mut details = serde_json::Map::new();
                if let Some(timezone) = timezone {
                    details.insert("timezone".to_owned(), json!(timezone));
                }
                if let Some(count) = test_account_filters {
                    details.insert("test_account_filters".to_owned(), json!(count));
                }
                Value::Object(details)
            }
            Self::DefinitionStored { kind, version }
            | Self::DefinitionDeleted { kind, version } => {
                json!({"kind": kind.as_str(), "version": version})
            }
            Self::AccessPolicyCreated { version }
            | Self::AccessPolicyUpdated { version }
            | Self::AccessPolicyDeleted { version } => json!({ "version": version }),
            Self::AccessPolicyAssigned { policy, subject }
            | Self::AccessPolicyUnassigned { policy, subject } => json!({
                "policy": policy,
                "subject_type": subject.kind(),
                "subject_id": subject.id(),
            }),
            Self::ErasureRequested { subject_kind } => json!({ "subject_kind": subject_kind }),
            _ => json!({}),
        }
    }
}

pub struct AuditEvent {
    pub org: Uuid,
    pub project: Option<Uuid>,
    pub actor: Actor,
    pub resource_id: Uuid,
    pub details: AuditDetails,
}

#[derive(Default)]
pub struct AuditFilter {
    pub org: Option<Uuid>,
    pub project: Option<Uuid>,
    pub actor: Option<Actor>,
    /// Inclusive lower bound.
    pub since: Option<DateTime<Utc>>,
    /// Exclusive upper bound.
    pub until: Option<DateTime<Utc>>,
}

#[derive(Debug)]
pub struct AuditRow {
    pub id: i64,
    pub at: DateTime<Utc>,
    pub org: Option<Uuid>,
    pub project: Option<Uuid>,
    pub actor_type: String,
    pub actor_id: String,
    pub action: String,
    pub resource_type: String,
    pub resource_id: Uuid,
    pub details: Value,
}

/// Writes the audit row inside the caller's mutation transaction, so both
/// commit or neither does.
pub async fn emit(tx: &mut Transaction<'_, Postgres>, event: AuditEvent) -> Result<()> {
    sqlx::query(
        "INSERT INTO audit_log
             (org_id, project_id, actor_type, actor_id, action, resource_type,
              resource_id, details)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
    )
    .bind(event.org)
    .bind(event.project)
    .bind(event.actor.kind())
    .bind(event.actor.id())
    .bind(event.details.action())
    .bind(event.details.resource_type())
    .bind(event.resource_id)
    .bind(event.details.json())
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn event(org: Uuid, actor: &Actor, resource_id: Uuid, details: AuditDetails) -> AuditEvent {
    AuditEvent {
        org,
        project: None,
        actor: actor.clone(),
        resource_id,
        details,
    }
}

/// Token expiry must lie in the future when the token is created.
fn check_expiry(expires_at: Option<DateTime<Utc>>) -> Result<()> {
    if expires_at.is_some_and(|at| at <= Utc::now()) {
        return Err(Error::Invalid(
            "token expiry must be in the future".to_owned(),
        ));
    }
    Ok(())
}

/// Scopes are a set. Order and duplicates do not change a token.
fn scope_set(scopes: &[Scope]) -> Vec<&'static str> {
    let mut names: Vec<&'static str> = scopes.iter().map(|scope| scope.as_str()).collect();
    names.sort_unstable();
    names.dedup();
    names
}

/// Mints a token: the plaintext, its stored prefix and its SHA-256 hash.
fn mint_token() -> (String, String, Vec<u8>) {
    let plaintext = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let prefix = plaintext[..8].to_owned();
    let hash = Sha256::digest(plaintext.as_bytes()).to_vec();
    (plaintext, prefix, hash)
}

/// HTTP issuance attenuates: a child cannot broaden its issuer's role, scopes,
/// project pin, or become a platform actor.
fn attenuate(new: &NewApiToken, issuer: &Principal) -> Result<()> {
    let scoped = issuer.for_org(new.org).ok_or(Error::Unauthorized)?;
    if new.min_role > scoped.role
        || new
            .scopes
            .iter()
            .any(|scope| !scoped.scopes.contains(scope))
        || (scoped.actor != Actor::Platform && new.actor == Actor::Platform)
        || scoped.project.is_some_and(|pin| new.project != Some(pin))
    {
        return Err(Error::Unauthorized);
    }
    Ok(())
}

fn member_row(row: PgRow) -> Result<Member> {
    Ok(Member {
        id: row.get("id"),
        org: row.get("org_id"),
        user_id: row.get("user_id"),
        email: row.get("email"),
        role: row.get::<String, _>("role").parse()?,
        version: row.get("version"),
        managed_by: row.get("managed_by"),
    })
}

fn account_row(row: PgRow) -> ServiceAccount {
    ServiceAccount {
        id: row.get("id"),
        org: row.get("org_id"),
        name: row.get("name"),
        disabled: row.get("disabled"),
        version: row.get("version"),
        managed_by: row.get("managed_by"),
    }
}

const TOKEN_COLUMNS: &str = "id, prefix, org_id, member_id, service_account_id, project_id,
    scopes, min_role, expires_at, last_used_at, revoked_at, version, managed_by";

fn token_row(row: PgRow) -> Result<ApiTokenSummary> {
    Ok(ApiTokenSummary {
        id: row.get("id"),
        prefix: row.get("prefix"),
        org: row.get("org_id"),
        actor: match (
            row.get::<Option<Uuid>, _>("member_id"),
            row.get::<Option<Uuid>, _>("service_account_id"),
        ) {
            (Some(id), _) => Actor::Member(id),
            (_, Some(id)) => Actor::ServiceAccount(id),
            _ => Actor::Platform,
        },
        project: row.get("project_id"),
        scopes: row
            .get::<Vec<String>, _>("scopes")
            .iter()
            .map(|s| s.parse())
            .collect::<Result<_>>()?,
        min_role: row.get::<String, _>("min_role").parse()?,
        expires_at: row.get("expires_at"),
        last_used_at: row.get("last_used_at"),
        revoked_at: row.get("revoked_at"),
        version: row.get("version"),
        managed_by: row.get("managed_by"),
    })
}

impl Control {
    /// Serializes every membership change for an org, including the creation
    /// of its first member, so last-owner protection cannot race.
    async fn lock_org(tx: &mut Transaction<'_, Postgres>, org: Uuid) -> Result<()> {
        let row = sqlx::query("SELECT id FROM orgs WHERE id = $1 FOR UPDATE")
            .bind(org)
            .fetch_optional(&mut **tx)
            .await?;
        if row.is_none() {
            return Err(Error::NotFound("org"));
        }
        Ok(())
    }

    /// Removing or demoting the last owner fails. The caller holds the org lock,
    /// so the count is authoritative. `next` is `None` for removal.
    async fn guard_last_owner(
        tx: &mut Transaction<'_, Postgres>,
        org: Uuid,
        current: Role,
        next: Option<Role>,
    ) -> Result<()> {
        if current == Role::Owner && next != Some(Role::Owner) {
            let owners: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM members
                 WHERE org_id = $1 AND role = 'owner' AND deleted_at IS NULL",
            )
            .bind(org)
            .fetch_one(&mut **tx)
            .await?;
            if owners == 1 {
                return Err(Error::Conflict(
                    "cannot remove or demote the last owner".to_owned(),
                ));
            }
        }
        Ok(())
    }

    pub async fn add_member(
        &self,
        org: Uuid,
        user: &str,
        email: &str,
        role: Role,
        actor: &Actor,
    ) -> Result<Member> {
        if user.trim().is_empty() || email.trim().is_empty() {
            return Err(Error::Invalid(
                "member user_id and email must not be empty".to_owned(),
            ));
        }
        let mut tx = self.pool.begin().await?;
        Self::lock_org(&mut tx, org).await?;
        check_subject_free(&mut tx, org, user, None).await?;
        // A re-added subject is a new identity: the old row stays a tombstone
        // with its own id, so bindings made to the removed member cannot resolve
        // through the newcomer (migration 011 makes uniqueness live-only).
        let id = Uuid::new_v4();
        let row = sqlx::query(
            "INSERT INTO members (id, org_id, user_id, email, role)
             VALUES ($1, $2, $3, $4, $5)
             RETURNING id, version",
        )
        .bind(id)
        .bind(org)
        .bind(user)
        .bind(email)
        .bind(role.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(conflict)?;
        let id: Uuid = row.get("id");
        let version: i64 = row.get("version");
        emit(
            &mut tx,
            event(org, actor, id, AuditDetails::MemberAdded { role }),
        )
        .await?;
        tx.commit().await?;
        Ok(Member {
            id,
            org,
            user_id: user.to_owned(),
            email: email.to_owned(),
            role,
            version,
            managed_by: None,
        })
    }

    pub async fn list_members(&self, org: Uuid) -> Result<Vec<Member>> {
        let rows = sqlx::query(
            "SELECT id, org_id, user_id, email, role, version, managed_by
             FROM members WHERE org_id = $1 AND deleted_at IS NULL ORDER BY id",
        )
        .bind(org)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(member_row).collect()
    }

    /// The member a reference names: the UUID when one matches, else the IdP
    /// subject. A subject that happens to be a UUID is still reachable.
    pub async fn member_by_reference(&self, org: Uuid, reference: &Reference) -> Result<Member> {
        let row = sqlx::query(
            "SELECT id, org_id, user_id, email, role, version, managed_by
             FROM members WHERE org_id = $1 AND deleted_at IS NULL
               AND (id = $2 OR user_id = $3)
             ORDER BY (id = $2) DESC NULLS LAST LIMIT 1",
        )
        .bind(org)
        .bind(reference.id)
        .bind(&reference.natural)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("member"))?;
        member_row(row)
    }

    /// Creates the member a reference names, or replaces its document. Changing
    /// nothing reports `Unchanged`. Owner grants are the caller's to authorize;
    /// `owner_only` re-checks a target that became an owner after the caller's
    /// authorization, so a concurrent promotion cannot be demoted by an admin.
    pub async fn put_member(
        &self,
        org: Uuid,
        reference: &Reference,
        put: MemberPut,
        pre: &Precondition,
        owner_only: bool,
        actor: &Actor,
    ) -> Result<Written<Member>> {
        if put.email.trim().is_empty() {
            return Err(Error::Invalid("member email must not be empty".to_owned()));
        }
        if let Some(Some(owner)) = &put.managed_by {
            validate_owner(owner)?;
        }
        let mut tx = self.pool.begin().await?;
        Self::lock_org(&mut tx, org).await?;
        let Some(current) = lock_member_by_reference(&mut tx, org, reference).await? else {
            check_absent(pre)?;
            check_owner(None, &put.managed_by, pre.marker.as_deref())?;
            // The row id is minted, not taken from a UUID segment: `user_id` is the natural
            // key and is unique per org, while `members.id` is global (migrations/002).
            let user_id = natural_key(reference, put.user_id.as_deref(), "member.user_id")?;
            let id = Uuid::new_v4();
            if user_id.trim().is_empty() {
                return Err(Error::Invalid(
                    "member user_id must not be empty".to_owned(),
                ));
            }
            check_subject_free(&mut tx, org, &user_id, None).await?;
            let managed_by = put.managed_by.flatten();
            // As in add_member: a re-added subject is a new identity, never the
            // tombstone's row.
            let row = sqlx::query(
                "INSERT INTO members (id, org_id, user_id, email, role, managed_by)
                 VALUES ($1, $2, $3, $4, $5, $6)
                 RETURNING id, version",
            )
            .bind(id)
            .bind(org)
            .bind(&user_id)
            .bind(&put.email)
            .bind(put.role.as_str())
            .bind(&managed_by)
            .fetch_one(&mut *tx)
            .await
            .map_err(conflict)?;
            let id: Uuid = row.get("id");
            let version: i64 = row.get("version");
            emit(
                &mut tx,
                event(org, actor, id, AuditDetails::MemberAdded { role: put.role }),
            )
            .await?;
            tx.commit().await?;
            return Ok(Written::Created(Member {
                id,
                org,
                user_id,
                email: put.email,
                role: put.role,
                version,
                managed_by,
            }));
        };
        if owner_only && current.role == Role::Owner {
            return Err(Error::Unauthorized);
        }
        let matched_by_id = reference.id == Some(current.id);
        check_owner(
            current.managed_by.as_deref(),
            &put.managed_by,
            pre.marker.as_deref(),
        )?;
        check_etag(
            &etag_tag(current.id, current.version),
            current.version,
            pre,
            true,
        )?;
        let user_id = update_natural(
            reference,
            matched_by_id,
            &current.user_id,
            put.user_id.as_deref(),
            "member.user_id",
        )?;
        if user_id != current.user_id {
            check_subject_free(&mut tx, org, &user_id, Some(current.id)).await?;
        }
        Self::guard_last_owner(&mut tx, org, current.role, Some(put.role)).await?;
        let next = Member {
            id: current.id,
            org,
            user_id,
            email: put.email,
            role: put.role,
            version: current.version,
            managed_by: match put.managed_by {
                None => current.managed_by.clone(),
                Some(owner) => owner,
            },
        };
        if next.user_id == current.user_id
            && next.email == current.email
            && next.role == current.role
            && next.managed_by == current.managed_by
        {
            return Ok(Written::Unchanged(current));
        }
        sqlx::query(
            "UPDATE members SET user_id = $3, email = $4, role = $5, managed_by = $6,
                                version = version + 1
             WHERE org_id = $1 AND id = $2",
        )
        .bind(org)
        .bind(next.id)
        .bind(&next.user_id)
        .bind(&next.email)
        .bind(next.role.as_str())
        .bind(&next.managed_by)
        .execute(&mut *tx)
        .await
        .map_err(crate::conflict)?;
        let details = if next.role == current.role {
            AuditDetails::MemberUpdated
        } else {
            AuditDetails::MemberRoleChanged { role: next.role }
        };
        emit(&mut tx, event(org, actor, next.id, details)).await?;
        tx.commit().await?;
        Ok(Written::Updated(Member {
            version: current.version + 1,
            ..next
        }))
    }

    pub async fn change_member_role(
        &self,
        org: Uuid,
        id: Uuid,
        role: Role,
        pre: &Precondition,
        owner_only: bool,
        actor: &Actor,
    ) -> Result<()> {
        self.update_member(org, id, Some(role), pre, owner_only, actor)
            .await
    }

    pub async fn remove_member(
        &self,
        org: Uuid,
        id: Uuid,
        pre: &Precondition,
        owner_only: bool,
        actor: &Actor,
    ) -> Result<()> {
        self.update_member(org, id, None, pre, owner_only, actor)
            .await
    }

    /// Role change or removal of one member. Removing or demoting the last owner
    /// fails. A role that is already set is a no-op.
    async fn update_member(
        &self,
        org: Uuid,
        id: Uuid,
        role: Option<Role>,
        pre: &Precondition,
        owner_only: bool,
        actor: &Actor,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        Self::lock_org(&mut tx, org).await?;
        let current = lock_member_by_id(&mut tx, org, id)
            .await?
            .ok_or(Error::NotFound("member"))?;
        if owner_only && current.role == Role::Owner {
            return Err(Error::Unauthorized);
        }
        check_owner(current.managed_by.as_deref(), &None, pre.marker.as_deref())?;
        check_etag(
            &etag_tag(current.id, current.version),
            current.version,
            pre,
            true,
        )?;
        if role.is_none() {
            // Removing a member deletes its tokens (`api_tokens.member_id` cascades), so each
            // live token is a managed row, and the marker must present its owner too. An
            // already revoked token is inert and cannot have two owners block removal.
            let owners: Vec<String> = sqlx::query_scalar(
                "SELECT managed_by FROM api_tokens
                 WHERE org_id = $1 AND member_id = $2 AND managed_by IS NOT NULL
                   AND revoked_at IS NULL",
            )
            .bind(org)
            .bind(id)
            .fetch_all(&mut *tx)
            .await?;
            for owner in &owners {
                check_owner(Some(owner.as_str()), &None, pre.marker.as_deref())?;
            }
            // Removing a member revokes its tokens: they stay as tombstones so their
            // ids and versions are never reused, and none can authenticate.
            sqlx::query(
                "UPDATE api_tokens SET revoked_at = now(), version = version + 1
                 WHERE org_id = $1 AND member_id = $2 AND revoked_at IS NULL",
            )
            .bind(org)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        }
        Self::guard_last_owner(&mut tx, org, current.role, role).await?;
        let details = match role {
            Some(role) if role == current.role => return Ok(()),
            Some(role) => {
                sqlx::query(
                    "UPDATE members SET role = $3, version = version + 1
                     WHERE org_id = $1 AND id = $2",
                )
                .bind(org)
                .bind(id)
                .bind(role.as_str())
                .execute(&mut *tx)
                .await?;
                AuditDetails::MemberRoleChanged { role }
            }
            None => {
                sqlx::query(
                    "UPDATE members SET deleted_at = now(), version = version + 1
                     WHERE org_id = $1 AND id = $2 AND deleted_at IS NULL",
                )
                .bind(org)
                .bind(id)
                .execute(&mut *tx)
                .await?;
                AuditDetails::MemberRemoved
            }
        };
        emit(&mut tx, event(org, actor, id, details)).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn list_service_accounts(&self, org: Uuid) -> Result<Vec<ServiceAccount>> {
        let rows = sqlx::query(
            "SELECT id, org_id, name, disabled, version, managed_by
             FROM service_accounts WHERE org_id = $1 ORDER BY id",
        )
        .bind(org)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(account_row).collect())
    }

    /// The service account a reference names: the UUID when one matches, else
    /// its name.
    pub async fn service_account_by_reference(
        &self,
        org: Uuid,
        reference: &Reference,
    ) -> Result<ServiceAccount> {
        let row = sqlx::query(
            "SELECT id, org_id, name, disabled, version, managed_by
             FROM service_accounts WHERE org_id = $1 AND (id = $2 OR name = $3)
             ORDER BY (id = $2) DESC NULLS LAST LIMIT 1",
        )
        .bind(org)
        .bind(reference.id)
        .bind(&reference.natural)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("service account"))?;
        Ok(account_row(row))
    }

    pub async fn create_service_account(
        &self,
        org: Uuid,
        name: &str,
        actor: &Actor,
    ) -> Result<ServiceAccount> {
        if name.trim().is_empty() {
            return Err(Error::Invalid(
                "service account name must not be empty".to_owned(),
            ));
        }
        validate_natural_key(name, "service_account.name")?;
        let id = Uuid::new_v4();
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(
            "INSERT INTO service_accounts (id, org_id, name, version)
             VALUES ($1, $2, $3,
                     (SELECT coalesce(max(version), 0) + 1 FROM service_accounts WHERE org_id = $2))
             RETURNING version",
        )
        .bind(id)
        .bind(org)
        .bind(name)
        .fetch_one(&mut *tx)
        .await
        .map_err(crate::conflict)?;
        let version: i64 = row.get("version");
        emit(
            &mut tx,
            event(org, actor, id, AuditDetails::ServiceAccountCreated),
        )
        .await?;
        tx.commit().await?;
        Ok(ServiceAccount {
            id,
            org,
            name: name.to_owned(),
            disabled: false,
            version,
            managed_by: None,
        })
    }

    /// Creates the service account a reference names, or replaces its document.
    pub async fn put_service_account(
        &self,
        org: Uuid,
        reference: &Reference,
        put: ServiceAccountPut,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<Written<ServiceAccount>> {
        if let Some(Some(owner)) = &put.managed_by {
            validate_owner(owner)?;
        }
        let mut tx = self.pool.begin().await?;
        let Some(current) = lock_account_by_reference(&mut tx, org, reference).await? else {
            check_absent(pre)?;
            check_owner(None, &put.managed_by, pre.marker.as_deref())?;
            let (id, name) = create_key(reference, put.name.as_deref(), "service_account.name")?;
            if name.trim().is_empty() {
                return Err(Error::Invalid(
                    "service account name must not be empty".to_owned(),
                ));
            }
            validate_natural_key(&name, "service_account.name")?;
            let managed_by = put.managed_by.flatten();
            let row = sqlx::query(
                "INSERT INTO service_accounts (id, org_id, name, disabled, managed_by, version)
                 VALUES ($1, $2, $3, $4, $5,
                         (SELECT coalesce(max(version), 0) + 1 FROM service_accounts WHERE org_id = $2))
                 RETURNING version",
            )
            .bind(id)
            .bind(org)
            .bind(&name)
            .bind(put.disabled)
            .bind(&managed_by)
            .fetch_one(&mut *tx)
            .await
            .map_err(crate::conflict)?;
            let version: i64 = row.get("version");
            emit(
                &mut tx,
                event(org, actor, id, AuditDetails::ServiceAccountCreated),
            )
            .await?;
            tx.commit().await?;
            return Ok(Written::Created(ServiceAccount {
                id,
                org,
                name,
                disabled: put.disabled,
                version,
                managed_by,
            }));
        };
        let matched_by_id = reference.id == Some(current.id);
        check_owner(
            current.managed_by.as_deref(),
            &put.managed_by,
            pre.marker.as_deref(),
        )?;
        check_etag(
            &etag_tag(current.id, current.version),
            current.version,
            pre,
            true,
        )?;
        let name = update_natural(
            reference,
            matched_by_id,
            &current.name,
            put.name.as_deref(),
            "service_account.name",
        )?;
        if name != current.name {
            validate_natural_key(&name, "service_account.name")?;
        }
        let next = ServiceAccount {
            id: current.id,
            org,
            name,
            disabled: put.disabled,
            version: current.version,
            managed_by: match put.managed_by {
                None => current.managed_by.clone(),
                Some(owner) => owner,
            },
        };
        if next.name == current.name
            && next.disabled == current.disabled
            && next.managed_by == current.managed_by
        {
            return Ok(Written::Unchanged(current));
        }
        sqlx::query(
            "UPDATE service_accounts SET name = $3, disabled = $4, managed_by = $5,
                                         version = version + 1
             WHERE org_id = $1 AND id = $2",
        )
        .bind(org)
        .bind(next.id)
        .bind(&next.name)
        .bind(next.disabled)
        .bind(&next.managed_by)
        .execute(&mut *tx)
        .await
        .map_err(crate::conflict)?;
        let details = if next.disabled == current.disabled {
            AuditDetails::ServiceAccountUpdated
        } else {
            AuditDetails::ServiceAccountDisabled {
                disabled: next.disabled,
            }
        };
        emit(&mut tx, event(org, actor, next.id, details)).await?;
        tx.commit().await?;
        Ok(Written::Updated(ServiceAccount {
            version: current.version + 1,
            ..next
        }))
    }

    /// Disables or enables one service account. Setting the current value is a
    /// no-op.
    pub async fn set_service_account_disabled(
        &self,
        org: Uuid,
        id: Uuid,
        disabled: bool,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<ServiceAccount> {
        let mut tx = self.pool.begin().await?;
        let current = lock_account_by_id(&mut tx, org, id).await?;
        check_owner(current.managed_by.as_deref(), &None, pre.marker.as_deref())?;
        check_etag(
            &etag_tag(current.id, current.version),
            current.version,
            pre,
            true,
        )?;
        if current.disabled == disabled {
            return Ok(current);
        }
        sqlx::query(
            "UPDATE service_accounts SET disabled = $3, version = version + 1
             WHERE org_id = $1 AND id = $2",
        )
        .bind(org)
        .bind(id)
        .bind(disabled)
        .execute(&mut *tx)
        .await?;
        let details = AuditDetails::ServiceAccountDisabled { disabled };
        emit(&mut tx, event(org, actor, id, details)).await?;
        tx.commit().await?;
        Ok(ServiceAccount {
            disabled,
            version: current.version + 1,
            ..current
        })
    }

    /// Creates a token; the plaintext is returned here and nowhere else.
    /// Prefix and SHA-256 hash are what the database keeps.
    pub async fn create_api_token(
        &self,
        new: NewApiToken,
        actor: &Actor,
    ) -> Result<CreatedApiToken> {
        // The column keeps microseconds; normalize once so the create response and a
        // later read name the same instant.
        let new = NewApiToken {
            expires_at: new.expires_at.map(|at| at.trunc_subsecs(6)),
            ..new
        };
        check_expiry(new.expires_at)?;
        let id = Uuid::new_v4();
        let (plaintext, prefix, hash) = mint_token();
        let (member, service_account) = match new.actor {
            Actor::Member(id) => (Some(id), None),
            Actor::ServiceAccount(id) => (None, Some(id)),
            Actor::Platform => (None, None),
            Actor::Workload(_) => {
                return Err(Error::Invalid(
                    "api tokens cannot be minted for external workloads".to_owned(),
                ));
            }
        };
        let mut tx = self.pool.begin().await?;
        // Removal holds the org lock, so a token cannot be minted for a member removed
        // concurrently, and a token for an existing tombstone is refused.
        Self::lock_org(&mut tx, new.org).await?;
        live_member(&mut tx, new.org, &new.actor).await?;
        sqlx::query(
            "INSERT INTO api_tokens
                 (id, prefix, token_hash, org_id, member_id, service_account_id,
                  platform, project_id, scopes, min_role, expires_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)",
        )
        .bind(id)
        .bind(&prefix)
        .bind(&hash)
        .bind(new.org)
        .bind(member)
        .bind(service_account)
        .bind(new.actor == Actor::Platform)
        .bind(new.project)
        .bind(
            new.scopes
                .iter()
                .map(|scope| scope.as_str())
                .collect::<Vec<_>>(),
        )
        .bind(new.min_role.as_str())
        .bind(new.expires_at)
        .execute(&mut *tx)
        .await?;
        let summary = ApiTokenSummary {
            id,
            prefix: prefix.clone(),
            org: new.org,
            actor: new.actor.clone(),
            project: new.project,
            scopes: new.scopes.clone(),
            min_role: new.min_role,
            expires_at: new.expires_at,
            last_used_at: None,
            revoked_at: None,
            version: 1,
            managed_by: None,
        };
        let mut audit = event(new.org, actor, id, AuditDetails::TokenCreated);
        audit.project = new.project;
        emit(&mut tx, audit).await?;
        tx.commit().await?;
        Ok(CreatedApiToken {
            id,
            prefix,
            plaintext,
            summary,
        })
    }

    /// HTTP token issuance: the issuer's attenuation applies, then the token is
    /// created as [`Self::create_api_token`] does.
    pub async fn issue_api_token(
        &self,
        new: NewApiToken,
        issuer: &Principal,
    ) -> Result<CreatedApiToken> {
        require(issuer, Role::Admin, Scope::TokensWrite, new.org)?;
        attenuate(&new, issuer)?;
        self.create_api_token(new, &issuer.actor).await
    }

    /// Creates the token with the given id, or reads and checks an existing one.
    /// A token's configuration is fixed at creation: an update may change only
    /// its owner tag. A revoked token cannot be replayed.
    pub async fn put_api_token(
        &self,
        id: Uuid,
        new: NewApiToken,
        managed_by: OwnerUpdate,
        pre: &Precondition,
        issuer: &Principal,
    ) -> Result<ApiTokenWrite> {
        require(issuer, Role::Admin, Scope::TokensWrite, new.org)?;
        attenuate(&new, issuer)?;
        // The database keeps microseconds. Normalize the expiry once, so the insert, the
        // read back and the replay comparison all name the same instant.
        let new = NewApiToken {
            expires_at: new.expires_at.map(|at| at.trunc_subsecs(6)),
            ..new
        };
        if let Some(Some(owner)) = &managed_by {
            validate_owner(owner)?;
        }
        let mut tx = self.pool.begin().await?;
        Self::lock_org(&mut tx, new.org).await?;
        let row = sqlx::query(&format!(
            "SELECT {TOKEN_COLUMNS} FROM api_tokens WHERE org_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(new.org)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = row else {
            check_absent(pre)?;
            check_owner(None, &managed_by, pre.marker.as_deref())?;
            check_expiry(new.expires_at)?;
            live_member(&mut tx, new.org, &new.actor).await?;
            let (plaintext, prefix, hash) = mint_token();
            let (member, service_account) = match &new.actor {
                Actor::Member(member) => (Some(*member), None),
                Actor::ServiceAccount(account) => (None, Some(*account)),
                Actor::Platform => (None, None),
                Actor::Workload(_) => {
                    return Err(Error::Invalid(
                        "api tokens cannot be minted for external workloads".to_owned(),
                    ));
                }
            };
            let owner = managed_by.clone().flatten();
            sqlx::query(
                "INSERT INTO api_tokens
                     (id, prefix, token_hash, org_id, member_id, service_account_id,
                      platform, project_id, scopes, min_role, expires_at, managed_by)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
            )
            .bind(id)
            .bind(&prefix)
            .bind(&hash)
            .bind(new.org)
            .bind(member)
            .bind(service_account)
            .bind(new.actor == Actor::Platform)
            .bind(new.project)
            .bind(scope_set(&new.scopes))
            .bind(new.min_role.as_str())
            .bind(new.expires_at)
            .bind(&owner)
            .execute(&mut *tx)
            .await
            .map_err(conflict)?;
            let mut audit = event(new.org, &issuer.actor, id, AuditDetails::TokenCreated);
            audit.project = new.project;
            emit(&mut tx, audit).await?;
            let scopes = scope_set(&new.scopes)
                .iter()
                .map(|scope| scope.parse())
                .collect::<Result<Vec<_>>>()?;
            let summary = ApiTokenSummary {
                id,
                prefix,
                org: new.org,
                actor: new.actor,
                project: new.project,
                scopes,
                min_role: new.min_role,
                expires_at: new.expires_at,
                last_used_at: None,
                revoked_at: None,
                version: 1,
                managed_by: owner,
            };
            tx.commit().await?;
            return Ok(ApiTokenWrite {
                written: Written::Created(summary),
                plaintext: Some(plaintext),
            });
        };
        let stored = token_row(row)?;
        check_owner(
            stored.managed_by.as_deref(),
            &managed_by,
            pre.marker.as_deref(),
        )?;
        check_etag(
            &etag_tag(stored.id, stored.version),
            stored.version,
            pre,
            true,
        )?;
        if stored.revoked_at.is_some() {
            return Err(Error::Conflict("the api token is revoked".to_owned()));
        }
        let same_document = stored.actor == new.actor
            && scope_set(&stored.scopes) == scope_set(&new.scopes)
            && stored.project == new.project
            && stored.min_role == new.min_role
            && stored.expires_at == new.expires_at;
        if !same_document {
            return Err(Error::Conflict(
                "api token fields are fixed at creation; revoke it and create another".to_owned(),
            ));
        }
        let owner = match managed_by {
            None => stored.managed_by.clone(),
            Some(owner) => owner,
        };
        if owner == stored.managed_by {
            return Ok(ApiTokenWrite {
                written: Written::Unchanged(stored),
                plaintext: None,
            });
        }
        sqlx::query(
            "UPDATE api_tokens SET managed_by = $3, version = version + 1
             WHERE org_id = $1 AND id = $2",
        )
        .bind(new.org)
        .bind(id)
        .bind(&owner)
        .execute(&mut *tx)
        .await?;
        let mut audit = event(new.org, &issuer.actor, id, AuditDetails::TokenUpdated);
        audit.project = stored.project;
        emit(&mut tx, audit).await?;
        tx.commit().await?;
        Ok(ApiTokenWrite {
            written: Written::Updated(ApiTokenSummary {
                version: stored.version + 1,
                managed_by: owner,
                ..stored
            }),
            plaintext: None,
        })
    }

    /// Prefix lookup, then constant-time hash comparison. Revoked, expired and
    /// disabled-service-account tokens are rejected with one undistinguished
    /// error.
    pub async fn authenticate(&self, presented: &str) -> Result<Principal> {
        if presented.len() != 64 || !presented.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(Error::Unauthorized);
        }
        let hash = Sha256::digest(presented.as_bytes());
        let rows = sqlx::query(
            "SELECT t.id, t.token_hash, t.org_id, t.member_id, t.service_account_id,
                    t.project_id, t.scopes, t.min_role,
                    m.role AS member_role, s.disabled AS service_disabled
             FROM api_tokens t
             LEFT JOIN members m ON m.id = t.member_id AND m.deleted_at IS NULL
             LEFT JOIN service_accounts s ON s.id = t.service_account_id
             WHERE t.prefix = $1
               AND t.revoked_at IS NULL
               AND (t.expires_at IS NULL OR t.expires_at > now())",
        )
        .bind(&presented[..8])
        .fetch_all(&self.pool)
        .await?;
        for row in rows {
            let stored: Vec<u8> = row.get("token_hash");
            if !bool::from(stored.as_slice().ct_eq(hash.as_slice())) {
                continue;
            }
            if row.get::<Option<bool>, _>("service_disabled") == Some(true) {
                return Err(Error::Unauthorized);
            }
            let member: Option<Uuid> = row.get("member_id");
            let service_account: Option<Uuid> = row.get("service_account_id");
            let (actor, live_role) = match (member, service_account) {
                (Some(id), _) => {
                    // A deleted member is a tombstone; a token it left behind must not
                    // authenticate.
                    let Some(role) = row.get::<Option<String>, _>("member_role") else {
                        return Err(Error::Unauthorized);
                    };
                    (Actor::Member(id), role.parse()?)
                }
                (None, Some(id)) => (Actor::ServiceAccount(id), Role::Member),
                (None, None) => (Actor::Platform, Role::Owner),
            };
            let ceiling: Role = row.get::<String, _>("min_role").parse()?;
            let id: Uuid = row.get("id");
            // Usage metadata must not turn a valid authentication into a failure.
            let _ = sqlx::query("UPDATE api_tokens SET last_used_at = now() WHERE id = $1")
                .bind(id)
                .execute(&self.pool)
                .await;
            let scopes: Vec<String> = row.get("scopes");
            let scopes = scopes
                .iter()
                .map(|scope| scope.parse())
                .collect::<Result<Vec<_>>>()?;
            return Ok(Principal::single_org(
                row.get("org_id"),
                actor,
                live_role.min(ceiling),
                scopes,
                row.get("project_id"),
            ));
        }
        Err(Error::Unauthorized)
    }
    /// The actor a query job recorded, resolved in `project`'s org.
    ///
    /// The label is `kind:id`, written by the API from the authenticated
    /// principal. A member's role is the one stored now, so a demotion is
    /// visible; a service account resolves as a member, which is its ceiling.
    /// The result carries every scope and no project pin: the job was already
    /// authorized for this project, and [`Control::resolve_effective_access`]
    /// is what the cache needs. `Platform` has no access subject. An unknown
    /// label, actor or project is `NotFound`.
    pub async fn principal_for_label(&self, label: &str, project: Uuid) -> Result<Principal> {
        let (kind, id) = label
            .split_once(':')
            .ok_or_else(|| Error::NotFound("principal"))?;
        let actor_id: Uuid = id.parse().map_err(|_| Error::NotFound("principal"))?;
        let org: Option<Uuid> = sqlx::query_scalar("SELECT org_id FROM projects WHERE id = $1")
            .bind(project)
            .fetch_optional(&self.pool)
            .await?;
        let org = org.ok_or(Error::NotFound("project"))?;
        let (actor, role) = match kind {
            "member" => {
                let role: Option<String> =
                    sqlx::query_scalar("SELECT role FROM members WHERE org_id = $1 AND id = $2")
                        .bind(org)
                        .bind(actor_id)
                        .fetch_optional(&self.pool)
                        .await?;
                let role = role.ok_or(Error::NotFound("member"))?;
                (Actor::Member(actor_id), role.parse()?)
            }
            "service_account" => {
                let found: Option<Uuid> = sqlx::query_scalar(
                    "SELECT id FROM service_accounts WHERE org_id = $1 AND id = $2 AND disabled = false",
                )
                .bind(org)
                .bind(actor_id)
                .fetch_optional(&self.pool)
                .await?;
                found.ok_or(Error::NotFound("service account"))?;
                (Actor::ServiceAccount(actor_id), Role::Member)
            }
            _ => return Err(Error::NotFound("principal")),
        };
        Ok(Principal::single_org(
            org,
            actor,
            role,
            Scope::ALL.to_vec(),
            None,
        ))
    }

    /// Resolves all live org memberships for a verified OIDC human principal.
    /// Matches by `sub`, `preferred_username`, or case-insensitive `email`.
    /// Never synthesizes `Actor::Platform` — returns an empty `Vec` if unmapped.
    pub async fn resolve_oidc_memberships(
        &self,
        sub: &str,
        preferred_username: &str,
        email: &str,
    ) -> Result<Vec<OrgGrant>> {
        let rows = sqlx::query(
            "SELECT id, org_id, role FROM members
             WHERE deleted_at IS NULL
               AND (user_id = $1
                    OR ($2 != '' AND user_id = $2)
                    OR ($3 != '' AND lower(email) = lower($3)))
             ORDER BY org_id, id",
        )
        .bind(sub)
        .bind(preferred_username)
        .bind(email)
        .fetch_all(&self.pool)
        .await?;
        let mut grants = Vec::with_capacity(rows.len());
        let mut seen_orgs = std::collections::HashSet::new();
        for row in rows {
            let org_id: Uuid = row.get("org_id");
            if !seen_orgs.insert(org_id) {
                continue;
            }
            let member_id: Uuid = row.get("id");
            let role: Role = row.get::<String, _>("role").parse()?;
            let scopes = if role == Role::Viewer {
                Scope::ALL.into_iter().filter(|s| !s.is_write()).collect()
            } else {
                Scope::ALL.to_vec()
            };
            grants.push(OrgGrant {
                org_id,
                actor: Actor::Member(member_id),
                role,
                scopes,
            });
        }
        Ok(grants)
    }

    /// Resolves organizations matching a list of slugs (or `"*"` for all orgs).
    pub async fn resolve_orgs_by_slugs(&self, slugs: &[String]) -> Result<Vec<crate::Org>> {
        if slugs.is_empty() {
            return Ok(Vec::new());
        }
        let rows = if slugs.iter().any(|s| s == "*") {
            sqlx::query(
                "SELECT id, slug, name, version, managed_by, created_at FROM orgs ORDER BY id",
            )
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query(
                "SELECT id, slug, name, version, managed_by, created_at FROM orgs
                 WHERE slug = ANY($1) ORDER BY id",
            )
            .bind(slugs)
            .fetch_all(&self.pool)
            .await?
        };
        Ok(rows.into_iter().map(crate::orgs::org_row).collect())
    }

    /// Revokes a token. Revoking a revoked token is a no-op: no version bump and
    /// no audit row.
    pub async fn revoke_api_token(
        &self,
        org: Uuid,
        id: Uuid,
        pre: &Precondition,
        actor: &Actor,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(&format!(
            "SELECT {TOKEN_COLUMNS} FROM api_tokens WHERE org_id = $1 AND id = $2 FOR UPDATE"
        ))
        .bind(org)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::NotFound("token"))?;
        let stored = token_row(row)?;
        check_owner(stored.managed_by.as_deref(), &None, pre.marker.as_deref())?;
        check_etag(
            &etag_tag(stored.id, stored.version),
            stored.version,
            pre,
            true,
        )?;
        if stored.revoked_at.is_some() {
            return Ok(());
        }
        sqlx::query(
            "UPDATE api_tokens SET revoked_at = now(), version = version + 1
             WHERE org_id = $1 AND id = $2",
        )
        .bind(org)
        .bind(id)
        .execute(&mut *tx)
        .await?;
        let mut audit = event(org, actor, id, AuditDetails::TokenRevoked);
        audit.project = stored.project;
        emit(&mut tx, audit).await?;
        tx.commit().await?;
        Ok(())
    }

    /// One token's metadata, for reads and imports.
    pub async fn api_token(&self, org: Uuid, id: Uuid) -> Result<ApiTokenSummary> {
        let row = sqlx::query(&format!(
            "SELECT {TOKEN_COLUMNS} FROM api_tokens WHERE org_id = $1 AND id = $2"
        ))
        .bind(org)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("token"))?;
        token_row(row)
    }

    /// Listings expose authorization metadata, never credential material.
    pub async fn list_api_tokens(&self, org: Uuid) -> Result<Vec<ApiTokenSummary>> {
        let rows = sqlx::query(&format!(
            "SELECT {TOKEN_COLUMNS} FROM api_tokens WHERE org_id = $1 ORDER BY id"
        ))
        .bind(org)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter().map(token_row).collect()
    }

    pub async fn list_audit(&self, filter: &AuditFilter) -> Result<Vec<AuditRow>> {
        let rows = sqlx::query(
            "SELECT id, at, org_id, project_id, actor_type, actor_id, action,
                    resource_type, resource_id, details
             FROM audit_log
             WHERE ($1::uuid IS NULL OR org_id = $1)
               AND ($2::uuid IS NULL OR project_id = $2)
               AND ($3::text IS NULL OR actor_type = $3)
               AND ($4::text IS NULL OR actor_id = $4)
               AND ($5::timestamptz IS NULL OR at >= $5)
               AND ($6::timestamptz IS NULL OR at < $6)
             ORDER BY at, id",
        )
        .bind(filter.org)
        .bind(filter.project)
        .bind(filter.actor.as_ref().map(Actor::kind))
        .bind(filter.actor.as_ref().map(Actor::id))
        .bind(filter.since)
        .bind(filter.until)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().map(audit_row).collect())
    }
}

/// Locks the member a reference names within an org. `None` when nothing matches.
async fn lock_member_by_reference(
    tx: &mut Transaction<'_, Postgres>,
    org: Uuid,
    reference: &Reference,
) -> Result<Option<Member>> {
    let row = sqlx::query(
        "SELECT id, org_id, user_id, email, role, version, managed_by
         FROM members WHERE org_id = $1 AND deleted_at IS NULL
           AND (id = $2 OR user_id = $3)
         ORDER BY (id = $2) DESC NULLS LAST LIMIT 1 FOR UPDATE",
    )
    .bind(org)
    .bind(reference.id)
    .bind(&reference.natural)
    .fetch_optional(&mut **tx)
    .await?;
    row.map(member_row).transpose()
}

async fn lock_member_by_id(
    tx: &mut Transaction<'_, Postgres>,
    org: Uuid,
    id: Uuid,
) -> Result<Option<Member>> {
    let row = sqlx::query(
        "SELECT id, org_id, user_id, email, role, version, managed_by
         FROM members WHERE org_id = $1 AND id = $2 AND deleted_at IS NULL FOR UPDATE",
    )
    .bind(org)
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?;
    row.map(member_row).transpose()
}

async fn lock_account_by_reference(
    tx: &mut Transaction<'_, Postgres>,
    org: Uuid,
    reference: &Reference,
) -> Result<Option<ServiceAccount>> {
    let row = sqlx::query(
        "SELECT id, org_id, name, disabled, version, managed_by
         FROM service_accounts WHERE org_id = $1 AND (id = $2 OR name = $3)
         ORDER BY (id = $2) DESC NULLS LAST LIMIT 1 FOR UPDATE",
    )
    .bind(org)
    .bind(reference.id)
    .bind(&reference.natural)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(account_row))
}

async fn lock_account_by_id(
    tx: &mut Transaction<'_, Postgres>,
    org: Uuid,
    id: Uuid,
) -> Result<ServiceAccount> {
    let row = sqlx::query(
        "SELECT id, org_id, name, disabled, version, managed_by
         FROM service_accounts WHERE org_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(org)
    .bind(id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or(Error::NotFound("service account"))?;
    Ok(account_row(row))
}

fn audit_row(row: PgRow) -> AuditRow {
    AuditRow {
        id: row.get("id"),
        at: row.get("at"),
        org: row.get("org_id"),
        project: row.get("project_id"),
        actor_type: row.get("actor_type"),
        actor_id: row.get("actor_id"),
        action: row.get("action"),
        resource_type: row.get("resource_type"),
        resource_id: row.get("resource_id"),
        details: row.get("details"),
    }
}

/// Maps an audit row to OCSF 1.1: class 3001 Account Change for membership and
/// service accounts, class 6003 API Activity for tokens. Account Change has no
/// role-change activity, so `member.role` exports as 99 Other with the new role
/// kept in `unmapped.details`.
pub fn to_ocsf(row: &AuditRow) -> Value {
    let account_change = matches!(row.resource_type.as_str(), "member" | "service_account");
    let class_uid = if account_change { 3001 } else { 6003 };
    let activity_id = match row.action.as_str() {
        "member.add" | "service_account.create" | "token.create" => 1,
        "service_account.disable" if row.details["disabled"] == false => 2,
        "service_account.disable" => 4,
        "member.remove" => 5,
        "token.revoke" => 4,
        _ => 99,
    };
    let mut value = json!({
        "class_uid": class_uid,
        "category_uid": if account_change { 3 } else { 6 },
        "activity_id": activity_id,
        "type_uid": class_uid * 100 + activity_id,
        "time": row.at.timestamp_millis(),
        "severity_id": 1,
        "metadata": {
            "version": "1.1.0",
            "product": {
                "name": "turmeric",
                "vendor_name": "turmeric",
            },
        },
        "actor": {
            "user": {
                "uid": row.actor_id,
                "type": row.actor_type,
            },
        },
        "unmapped": {
            "org_id": row.org,
            "project_id": row.project,
            "audit_id": row.id,
            "details": row.details,
        },
    });
    if account_change {
        value["user"] = json!({ "uid": row.resource_id.to_string() });
    } else {
        value["api"] = json!({ "operation": row.action });
    }
    value
}

/// Writes one OCSF record per line.
pub fn export_ocsf_jsonl(rows: &[AuditRow], writer: &mut impl Write) -> std::io::Result<()> {
    for row in rows {
        serde_json::to_writer(&mut *writer, &to_ocsf(row))?;
        writer.write_all(b"\n")?;
    }
    Ok(())
}

/// A member subject must not parse as another member's id in the same org. A
/// reference resolves the id first (`member_by_reference`), so such a subject
/// would send every path that names it to the other member. `own` is the member
/// being renamed, which may keep its own id as its subject.
async fn check_subject_free(
    tx: &mut Transaction<'_, Postgres>,
    org: Uuid,
    subject: &str,
    own: Option<Uuid>,
) -> Result<()> {
    let Ok(id) = Uuid::parse_str(subject) else {
        return Ok(());
    };
    if own == Some(id) {
        return Ok(());
    }
    let taken: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM members WHERE org_id = $1 AND id = $2)")
            .bind(org)
            .bind(id)
            .fetch_one(&mut **tx)
            .await?;
    if taken {
        return Err(Error::Conflict(
            "member user_id names another member's id".to_owned(),
        ));
    }
    Ok(())
}

/// Refuses a token for a member that is not live in `org`. Removal holds the org
/// lock, so this check and the insert cannot interleave with a tombstoning delete.
async fn live_member(tx: &mut Transaction<'_, Postgres>, org: Uuid, actor: &Actor) -> Result<()> {
    if let Actor::Member(id) = actor {
        let live: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM members
                            WHERE org_id = $1 AND id = $2 AND deleted_at IS NULL)",
        )
        .bind(org)
        .bind(id)
        .fetch_one(&mut **tx)
        .await?;
        if !live {
            return Err(Error::NotFound("member"));
        }
    }
    Ok(())
}
