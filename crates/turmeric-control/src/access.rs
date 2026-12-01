//! Authoritative access policies and assignments (spec §10, §11).
//!
//! Policies and binding events are append-only. A policy has one stable id and
//! an increasing stored version; every update inserts a version and a deletion
//! inserts a tombstone version. Assignments are append-only events, so the
//! latest event for one `(project, subject, policy)` is its current state. The
//! resolver takes a repeatable-read snapshot and returns a single effective
//! context, never an allow-all fallback.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use serde_json::Value;
use sha2::{Digest, Sha256};
use sqlx::{Postgres, Row as _, Transaction};
use turmeric_query::{
    AccessSubject, Authority, EffectiveAccess, EffectivePolicy, EffectiveScope, KeySelector,
    PolicyDocument, PolicyError, Restrictions,
};
use uuid::Uuid;

use crate::{
    Actor, AuditDetails, AuditEvent, Control, Error, Principal, Result, emit, project_org,
};

/// The head of one access policy: its stable id and current non-tombstone
/// version. The document is validated when written and again on every read.
#[derive(Debug, Clone)]
pub struct AccessPolicy {
    pub id: Uuid,
    pub project: Uuid,
    pub version: i64,
    pub document: PolicyDocument,
    pub created_at: DateTime<Utc>,
}

/// The current version of a policy, tombstone included. A deleted policy has
/// no document and stays bound until an explicit unassignment event.
#[derive(Debug, Clone)]
pub struct AccessPolicyVersion {
    pub id: Uuid,
    pub project: Uuid,
    pub version: i64,
    pub document: Option<PolicyDocument>,
    pub deleted: bool,
    pub created_at: DateTime<Utc>,
}

/// The latest assignment event for one subject and policy.
#[derive(Debug, Clone)]
pub struct PolicyBinding {
    pub id: Uuid,
    pub sequence: i64,
    pub project: Uuid,
    pub subject: AccessSubject,
    pub policy: Uuid,
    /// True for an `assign` event, false for an `unassign` event.
    pub active: bool,
    pub created_at: DateTime<Utc>,
}

impl Control {
    /// Creates a policy at version 1 with a new stable id. The document is
    /// validated before the transaction starts; invalid input inserts nothing.
    pub async fn create_access_policy(
        &self,
        project: Uuid,
        document: Value,
        actor: &Actor,
    ) -> Result<AccessPolicy> {
        let document = valid_document(document)?;
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project).await?;
        let id = Uuid::new_v4();
        sqlx::query("INSERT INTO access_policies (id, project_id) VALUES ($1, $2)")
            .bind(id)
            .bind(project)
            .execute(&mut *tx)
            .await?;
        let stored = serde_json::to_value(&document).map_err(|error| {
            Error::Invalid(format!("access policy does not serialize: {error}"))
        })?;
        let row = sqlx::query(
            "INSERT INTO access_policy_versions
                 (policy_id, version, document, deleted)
             VALUES ($1, 1, $2, false)
             RETURNING created_at",
        )
        .bind(id)
        .bind(stored)
        .fetch_one(&mut *tx)
        .await?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project),
                actor: actor.clone(),
                resource_id: id,
                details: AuditDetails::AccessPolicyCreated { version: 1 },
            },
        )
        .await?;
        tx.commit().await?;
        Ok(AccessPolicy {
            id,
            project,
            version: 1,
            document,
            created_at: row.get("created_at"),
        })
    }

    /// Appends the next version. An identical document is a no-op and returns
    /// the current head, so retrying a write does not churn the authority.
    pub async fn update_access_policy(
        &self,
        project: Uuid,
        id: Uuid,
        document: Value,
        actor: &Actor,
    ) -> Result<AccessPolicy> {
        let document = valid_document(document)?;
        let stored = serde_json::to_value(&document).map_err(|error| {
            Error::Invalid(format!("access policy does not serialize: {error}"))
        })?;
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project).await?;
        lock_policy(&mut tx, project, id).await?;
        let row = sqlx::query(
            "SELECT version, document, deleted, created_at
             FROM access_policy_versions
             WHERE policy_id = $1
             ORDER BY version DESC
             LIMIT 1",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| missing_version(id))?;
        let version: i64 = row.get("version");
        let deleted: bool = row.get("deleted");
        if deleted {
            return Err(Error::Conflict("access policy is deleted".to_owned()));
        }
        if row.get::<Option<Value>, _>("document").as_ref() == Some(&stored) {
            let created_at = row.get("created_at");
            tx.commit().await?;
            return Ok(AccessPolicy {
                id,
                project,
                version,
                document,
                created_at,
            });
        }
        let next = version
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("access policy version exhausted".to_owned()))?;
        let row = sqlx::query(
            "INSERT INTO access_policy_versions
                 (policy_id, version, document, deleted)
             VALUES ($1, $2, $3, false)
             RETURNING created_at",
        )
        .bind(id)
        .bind(next)
        .bind(stored)
        .fetch_one(&mut *tx)
        .await?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project),
                actor: actor.clone(),
                resource_id: id,
                details: AuditDetails::AccessPolicyUpdated { version: next },
            },
        )
        .await?;
        tx.commit().await?;
        Ok(AccessPolicy {
            id,
            project,
            version: next,
            document,
            created_at: row.get("created_at"),
        })
    }

    /// Appends a tombstone version. Bound assignments are retained, so a
    /// deletion fails resolution closed instead of widening access; the
    /// subject must be explicitly unassigned to restore the unassigned
    /// default. Deleting an already deleted policy is a no-op.
    pub async fn delete_access_policy(
        &self,
        project: Uuid,
        id: Uuid,
        actor: &Actor,
    ) -> Result<AccessPolicyVersion> {
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project).await?;
        lock_policy(&mut tx, project, id).await?;
        let row = sqlx::query(
            "SELECT version, document, deleted, created_at
             FROM access_policy_versions
             WHERE policy_id = $1
             ORDER BY version DESC
             LIMIT 1",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| missing_version(id))?;
        let version: i64 = row.get("version");
        let deleted: bool = row.get("deleted");
        if deleted {
            let created_at = row.get("created_at");
            tx.commit().await?;
            return Ok(AccessPolicyVersion {
                id,
                project,
                version,
                document: None,
                deleted: true,
                created_at,
            });
        }
        let next = version
            .checked_add(1)
            .ok_or_else(|| Error::Conflict("access policy version exhausted".to_owned()))?;
        let row = sqlx::query(
            "INSERT INTO access_policy_versions
                 (policy_id, version, document, deleted)
             VALUES ($1, $2, NULL, true)
             RETURNING created_at",
        )
        .bind(id)
        .bind(next)
        .fetch_one(&mut *tx)
        .await?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project),
                actor: actor.clone(),
                resource_id: id,
                details: AuditDetails::AccessPolicyDeleted { version: next },
            },
        )
        .await?;
        tx.commit().await?;
        Ok(AccessPolicyVersion {
            id,
            project,
            version: next,
            document: None,
            deleted: true,
            created_at: row.get("created_at"),
        })
    }

    /// Reads the current version of one policy, tombstone included. Corrupt or
    /// missing stored state fails closed.
    pub async fn access_policy(&self, project: Uuid, id: Uuid) -> Result<AccessPolicyVersion> {
        let belongs: Option<Uuid> = sqlx::query_scalar(
            "SELECT project_id FROM access_policies WHERE id = $1 AND project_id = $2",
        )
        .bind(id)
        .bind(project)
        .fetch_optional(&self.pool)
        .await?;
        if belongs.is_none() {
            return Err(Error::NotFound("access policy"));
        }
        let row = sqlx::query(
            "SELECT version, document, deleted, created_at
             FROM access_policy_versions
             WHERE policy_id = $1
             ORDER BY version DESC
             LIMIT 1",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| missing_version(id))?;
        let version: i64 = row.get("version");
        let deleted: bool = row.get("deleted");
        let created_at = row.get("created_at");
        let document = if deleted {
            None
        } else {
            let value: Value = row
                .get::<Option<Value>, _>("document")
                .ok_or_else(|| missing_document(id, version))?;
            Some(
                PolicyDocument::parse_value(value)
                    .map_err(|error| invalid_stored_document(id, version, error))?,
            )
        };
        Ok(AccessPolicyVersion {
            id,
            project,
            version,
            document,
            deleted,
            created_at,
        })
    }

    /// Lists active policy heads. Tombstones stay readable through
    /// [`Control::access_policy`] but are not listed.
    pub async fn list_access_policies(&self, project: Uuid) -> Result<Vec<AccessPolicy>> {
        let rows = sqlx::query(
            "SELECT p.id, v.version, v.document, v.created_at
             FROM access_policies p
            LEFT JOIN LATERAL (
                SELECT version, document, deleted, created_at
                FROM access_policy_versions
                WHERE policy_id = p.id
                ORDER BY version DESC
                LIMIT 1
            ) v ON true
            WHERE p.project_id = $1 AND v.deleted IS NOT TRUE
             ORDER BY p.id",
        )
        .bind(project)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let id: Uuid = row.get("id");
                let version = row
                    .get::<Option<i64>, _>("version")
                    .ok_or_else(|| missing_version(id))?;
                let value: Value = row
                    .get::<Option<Value>, _>("document")
                    .ok_or_else(|| missing_document(id, version))?;
                let created_at = row
                    .get::<Option<DateTime<Utc>>, _>("created_at")
                    .ok_or_else(|| missing_version(id))?;
                let document = PolicyDocument::parse_value(value)
                    .map_err(|error| invalid_stored_document(id, version, error))?;
                Ok(AccessPolicy {
                    id,
                    project,
                    version,
                    document,
                    created_at,
                })
            })
            .collect()
    }

    /// Assigns a policy to a member row or service account in the project's
    /// org. Repeated identical assignment is a no-op and audits nothing.
    pub async fn assign_access_policy(
        &self,
        project: Uuid,
        subject: AccessSubject,
        policy: Uuid,
        actor: &Actor,
    ) -> Result<PolicyBinding> {
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project).await?;
        lock_subject(&mut tx, org, subject).await?;
        lock_policy(&mut tx, project, policy).await?;
        let (_, deleted) = latest_policy_state(&mut tx, policy)
            .await?
            .ok_or_else(|| missing_version(policy))?;
        if deleted {
            return Err(Error::Conflict("access policy is deleted".to_owned()));
        }
        if let Some(current) = latest_binding(&mut tx, project, subject, policy).await?
            && current.active
        {
            tx.commit().await?;
            return Ok(current);
        }
        let binding = insert_binding(&mut tx, project, org, subject, policy, true, actor).await?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project),
                actor: actor.clone(),
                resource_id: binding.id,
                details: AuditDetails::AccessPolicyAssigned { policy, subject },
            },
        )
        .await?;
        tx.commit().await?;
        Ok(binding)
    }

    /// Explicitly removes an assignment. Repeated unassignment is a no-op.
    /// Unassignment works on a deleted policy, so an operator can restore the
    /// unassigned default without resurrecting the tombstone.
    pub async fn unassign_access_policy(
        &self,
        project: Uuid,
        subject: AccessSubject,
        policy: Uuid,
        actor: &Actor,
    ) -> Result<PolicyBinding> {
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, project).await?;
        lock_subject(&mut tx, org, subject).await?;
        lock_policy(&mut tx, project, policy).await?;
        let Some(current) = latest_binding(&mut tx, project, subject, policy).await? else {
            return Err(Error::NotFound("access policy assignment"));
        };
        if !current.active {
            tx.commit().await?;
            return Ok(current);
        }
        let binding = insert_binding(&mut tx, project, org, subject, policy, false, actor).await?;
        emit(
            &mut tx,
            AuditEvent {
                org,
                project: Some(project),
                actor: actor.clone(),
                resource_id: binding.id,
                details: AuditDetails::AccessPolicyUnassigned { policy, subject },
            },
        )
        .await?;
        tx.commit().await?;
        Ok(binding)
    }

    /// Latest binding event per policy for one subject, active or not.
    pub async fn access_policy_bindings(
        &self,
        project: Uuid,
        subject: AccessSubject,
    ) -> Result<Vec<PolicyBinding>> {
        let exists: Option<Uuid> = sqlx::query_scalar("SELECT id FROM projects WHERE id = $1")
            .bind(project)
            .fetch_optional(&self.pool)
            .await?;
        if exists.is_none() {
            return Err(Error::NotFound("project"));
        }
        let rows = sqlx::query(
            "SELECT DISTINCT ON (policy_id)
                 id, sequence, policy_id, action, created_at
             FROM access_policy_bindings
             WHERE project_id = $1 AND subject_type = $2 AND subject_id = $3
             ORDER BY policy_id, sequence DESC",
        )
        .bind(project)
        .bind(subject.kind())
        .bind(subject.id())
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let action: String = row.get("action");
                Ok(PolicyBinding {
                    id: row.get("id"),
                    sequence: row.get("sequence"),
                    project,
                    subject,
                    policy: row.get("policy_id"),
                    active: action == "assign",
                    created_at: row.get("created_at"),
                })
            })
            .collect()
    }

    /// Resolves the single effective access context for the authenticated
    /// actor in one project. The caller has already run the scope and role
    /// check for its route; this function additionally checks the token's
    /// project pin and the project/org/subject tenant relation. Role is never
    /// consulted, so an owner or admin with an assignment is restricted like
    /// any member. A platform token has no member row or service account to
    /// assign and is denied rather than treated as an implicit reader.
    pub async fn resolve_effective_access(
        &self,
        principal: &Principal,
        project: Uuid,
    ) -> Result<EffectiveAccess> {
        crate::require_project(principal, project)?;
        let subject = principal
            .actor
            .access_subject()
            .ok_or(Error::Unauthorized)?;

        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        let org = project_org_read(&mut tx, project).await?;
        if principal.org != org {
            return Err(Error::NotFound("project"));
        }
        let access = resolve_subject_in_snapshot(&mut tx, project, org, subject).await?;
        tx.commit().await?;
        Ok(access)
    }

    /// Resolves one subject's effective context in a project without a live
    /// request principal. Operational provisioning and the async executor use
    /// this after the subject was already authorized at submission; the
    /// repeatable-read resolution and tenant checks are the same as
    /// [`Self::resolve_effective_access`].
    pub async fn resolve_subject_access(
        &self,
        project: Uuid,
        subject: AccessSubject,
    ) -> Result<EffectiveAccess> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        let org = project_org_read(&mut tx, project).await?;
        let access = resolve_subject_in_snapshot(&mut tx, project, org, subject).await?;
        tx.commit().await?;
        Ok(access)
    }

    /// Resolves every recorded subject's effective context in one project.
    /// `bootstrap clickhouse-sync` provisions the distinct restriction sets
    /// this returns; no request data selects a subject. The one snapshot keeps
    /// the bindings, policy versions and documents consistent. A subject whose
    /// row was removed keeps its append-only history but is skipped: denying
    /// that subject must not stop provisioning every remaining one. A live
    /// subject whose active binding reaches a missing or deleted policy still
    /// fails the whole call closed, so a partial artifact is never published
    /// as ready.
    pub async fn project_access_contexts(&self, project: Uuid) -> Result<Vec<EffectiveAccess>> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        let org = project_org_read(&mut tx, project).await?;
        let rows = sqlx::query(
            "SELECT DISTINCT b.subject_type, b.subject_id
             FROM access_policy_bindings b
             WHERE b.project_id = $1
               AND (
                 (b.subject_type = 'member'
                  AND EXISTS (
                    SELECT 1 FROM members m
                    WHERE m.id = b.subject_id AND m.org_id = $2 AND m.deleted_at IS NULL
                  ))
                 OR (b.subject_type = 'service_account'
                     AND EXISTS (
                       SELECT 1 FROM service_accounts s
                       WHERE s.id = b.subject_id AND s.org_id = $2
                     ))
               )
             ORDER BY b.subject_type, b.subject_id",
        )
        .bind(project)
        .bind(org)
        .fetch_all(&mut *tx)
        .await?;
        let mut contexts = Vec::with_capacity(rows.len());
        for row in rows {
            let subject = access_subject_row(
                row.get::<String, _>("subject_type").as_str(),
                row.get("subject_id"),
            )?;
            contexts.push(resolve_subject_in_snapshot(&mut tx, project, org, subject).await?);
        }
        tx.commit().await?;
        Ok(contexts)
    }

    /// Resolves the context for a query job's recorded `kind:id` principal.
    ///
    /// The label was written by the API from the authenticated actor, so it is
    /// server-derived input. A platform token has no assignable subject and
    /// returns `None`; the executor then uses the explicit operator project
    /// path. A malformed label is an error, never an implicit reader.
    pub async fn resolve_recorded_access(
        &self,
        project: Uuid,
        principal: &str,
    ) -> Result<Option<EffectiveAccess>> {
        let Some((kind, id)) = principal.split_once(':') else {
            return Err(Error::Invalid(
                "query job principal is not the recorded kind:id form".into(),
            ));
        };
        if kind == "platform" {
            return Ok(None);
        }
        let id = Uuid::parse_str(id)
            .map_err(|_| Error::Invalid("query job principal has an invalid subject id".into()))?;
        let subject = access_subject_row(kind, id)?;
        self.resolve_subject_access(project, subject)
            .await
            .map(Some)
    }
}

async fn resolve_subject_in_snapshot(
    tx: &mut Transaction<'_, Postgres>,
    project: Uuid,
    org: Uuid,
    subject: AccessSubject,
) -> Result<EffectiveAccess> {
    let subject_exists: Option<Uuid> = match subject {
        AccessSubject::Member(id) => {
            sqlx::query_scalar(
                "SELECT id FROM members WHERE org_id = $1 AND id = $2 AND deleted_at IS NULL",
            )
            .bind(org)
            .bind(id)
            .fetch_optional(&mut **tx)
            .await?
        }
        AccessSubject::ServiceAccount(id) => {
            sqlx::query_scalar("SELECT id FROM service_accounts WHERE org_id = $1 AND id = $2")
                .bind(org)
                .bind(id)
                .fetch_optional(&mut **tx)
                .await?
        }
    };
    if subject_exists.is_none() {
        return Err(match subject {
            AccessSubject::Member(_) => Error::NotFound("member"),
            AccessSubject::ServiceAccount(_) => Error::NotFound("service account"),
        });
    }

    let revision: i64 = sqlx::query_scalar(
        "SELECT COALESCE(max(sequence), 0)
         FROM access_policy_bindings
         WHERE project_id = $1 AND subject_type = $2 AND subject_id = $3",
    )
    .bind(project)
    .bind(subject.kind())
    .bind(subject.id())
    .fetch_one(&mut **tx)
    .await?;

    let rows = sqlx::query(
        "WITH latest AS (
             SELECT DISTINCT ON (policy_id)
                 policy_id, id, action, sequence
             FROM access_policy_bindings
             WHERE project_id = $1 AND subject_type = $2 AND subject_id = $3
             ORDER BY policy_id, sequence DESC
         )
         SELECT l.policy_id, l.id AS binding_id, l.sequence,
                p.id AS policy_row, v.version, v.document, v.deleted
         FROM latest l
         LEFT JOIN access_policies p
             ON p.id = l.policy_id AND p.project_id = $1
         LEFT JOIN LATERAL (
             SELECT version, document, deleted
             FROM access_policy_versions
             WHERE policy_id = l.policy_id
             ORDER BY version DESC
             LIMIT 1
         ) v ON true
         WHERE l.action = 'assign'
         ORDER BY l.policy_id",
    )
    .bind(project)
    .bind(subject.kind())
    .bind(subject.id())
    .fetch_all(&mut **tx)
    .await?;

    let mut policies = Vec::with_capacity(rows.len());
    let mut documents = Vec::with_capacity(rows.len());
    for row in rows {
        let policy_id: Uuid = row.get("policy_id");
        if row.get::<Option<Uuid>, _>("policy_row").is_none() {
            return Err(Error::AccessUnavailable(format!(
                "access policy {policy_id} is referenced but missing"
            )));
        }
        let Some(version) = row.get::<Option<i64>, _>("version") else {
            return Err(missing_version(policy_id));
        };
        if row.get::<Option<bool>, _>("deleted") != Some(false) {
            return Err(Error::AccessUnavailable(format!(
                "access policy {policy_id} version {version} is deleted"
            )));
        }
        let Some(value) = row.get::<Option<Value>, _>("document") else {
            return Err(missing_document(policy_id, version));
        };
        let document = PolicyDocument::parse_value(value)
            .map_err(|error| invalid_stored_document(policy_id, version, error))?;
        policies.push(EffectivePolicy {
            policy_id,
            version,
            binding_id: row.get("binding_id"),
            binding_sequence: row.get("sequence"),
        });
        documents.push(document);
    }

    let authority = authority(project, subject, revision, &policies, &documents)?;
    let scope = if policies.is_empty() {
        EffectiveScope::Unrestricted
    } else {
        EffectiveScope::Restricted(merge_restrictions(&documents))
    };
    Ok(EffectiveAccess {
        project_id: project,
        subject,
        authority,
        scope,
        policies,
    })
}

async fn project_org_read(tx: &mut Transaction<'_, Postgres>, project: Uuid) -> Result<Uuid> {
    sqlx::query_scalar("SELECT org_id FROM projects WHERE id = $1")
        .bind(project)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or(Error::NotFound("project"))
}

fn access_subject_row(kind: &str, id: Uuid) -> Result<AccessSubject> {
    match kind {
        "member" => Ok(AccessSubject::Member(id)),
        "service_account" => Ok(AccessSubject::ServiceAccount(id)),
        other => Err(Error::Invalid(format!(
            "access subject type {other:?} is not member or service_account"
        ))),
    }
}

fn valid_document(value: Value) -> Result<PolicyDocument> {
    PolicyDocument::parse_value(value).map_err(|error| Error::Invalid(error.to_string()))
}

async fn lock_policy(
    tx: &mut Transaction<'_, Postgres>,
    project: Uuid,
    policy: Uuid,
) -> Result<()> {
    let row: Option<Uuid> = sqlx::query_scalar(
        "SELECT id FROM access_policies WHERE project_id = $1 AND id = $2 FOR UPDATE",
    )
    .bind(project)
    .bind(policy)
    .fetch_optional(&mut **tx)
    .await?;
    row.map(|_| ()).ok_or(Error::NotFound("access policy"))
}

async fn lock_subject(
    tx: &mut Transaction<'_, Postgres>,
    org: Uuid,
    subject: AccessSubject,
) -> Result<()> {
    let row: Option<Uuid> = match subject {
        AccessSubject::Member(id) => {
            sqlx::query_scalar(
                "SELECT id FROM members WHERE org_id = $1 AND id = $2 AND deleted_at IS NULL FOR UPDATE",
            )
            .bind(org)
            .bind(id)
            .fetch_optional(&mut **tx)
            .await?
        }
        AccessSubject::ServiceAccount(id) => {
            sqlx::query_scalar(
                "SELECT id FROM service_accounts WHERE org_id = $1 AND id = $2 FOR UPDATE",
            )
            .bind(org)
            .bind(id)
            .fetch_optional(&mut **tx)
            .await?
        }
    };
    row.map(|_| ()).ok_or(match subject {
        AccessSubject::Member(_) => Error::NotFound("member"),
        AccessSubject::ServiceAccount(_) => Error::NotFound("service account"),
    })
}

async fn latest_policy_state(
    tx: &mut Transaction<'_, Postgres>,
    policy: Uuid,
) -> Result<Option<(i64, bool)>> {
    let row = sqlx::query(
        "SELECT version, deleted
         FROM access_policy_versions
         WHERE policy_id = $1
         ORDER BY version DESC
         LIMIT 1",
    )
    .bind(policy)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(|row| (row.get("version"), row.get("deleted"))))
}

async fn latest_binding(
    tx: &mut Transaction<'_, Postgres>,
    project: Uuid,
    subject: AccessSubject,
    policy: Uuid,
) -> Result<Option<PolicyBinding>> {
    let row = sqlx::query(
        "SELECT id, sequence, action, created_at
         FROM access_policy_bindings
         WHERE project_id = $1 AND subject_type = $2 AND subject_id = $3
           AND policy_id = $4
         ORDER BY sequence DESC
         LIMIT 1",
    )
    .bind(project)
    .bind(subject.kind())
    .bind(subject.id())
    .bind(policy)
    .fetch_optional(&mut **tx)
    .await?;
    Ok(row.map(|row| {
        let action: String = row.get("action");
        PolicyBinding {
            id: row.get("id"),
            sequence: row.get("sequence"),
            project,
            subject,
            policy,
            active: action == "assign",
            created_at: row.get("created_at"),
        }
    }))
}

async fn insert_binding(
    tx: &mut Transaction<'_, Postgres>,
    project: Uuid,
    org: Uuid,
    subject: AccessSubject,
    policy: Uuid,
    active: bool,
    actor: &Actor,
) -> Result<PolicyBinding> {
    let id = Uuid::new_v4();
    let action = if active { "assign" } else { "unassign" };
    let row = sqlx::query(
        "INSERT INTO access_policy_bindings
             (id, project_id, org_id, subject_type, subject_id, policy_id, action,
              actor_type, actor_id)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
         RETURNING sequence, created_at",
    )
    .bind(id)
    .bind(project)
    .bind(org)
    .bind(subject.kind())
    .bind(subject.id())
    .bind(policy)
    .bind(action)
    .bind(actor.kind())
    .bind(actor.id())
    .fetch_one(&mut **tx)
    .await?;
    Ok(PolicyBinding {
        id,
        sequence: row.get("sequence"),
        project,
        subject,
        policy,
        active,
        created_at: row.get("created_at"),
    })
}

fn merge_restrictions(documents: &[PolicyDocument]) -> Restrictions {
    let mut restrictions = Restrictions::default();
    let mut columns = BTreeSet::new();
    let mut keys: BTreeSet<KeySelector> = BTreeSet::new();
    for document in documents {
        restrictions
            .predicates
            .extend(document.data_view.iter().cloned());
        columns.extend(document.hidden_columns.iter().copied());
        keys.extend(document.hidden_keys.iter().cloned());
    }
    restrictions.hidden_columns = columns.into_iter().collect();
    restrictions.hidden_keys = keys.into_iter().collect();
    restrictions
}

fn authority(
    project: Uuid,
    subject: AccessSubject,
    revision: i64,
    policies: &[EffectivePolicy],
    documents: &[PolicyDocument],
) -> Result<Authority> {
    let mut hasher = Sha256::new();
    hasher.update(b"turmeric.access.authority.v1\n");
    hasher.update(project.as_bytes());
    hasher.update(subject.kind().as_bytes());
    hasher.update(subject.id().as_bytes());
    hasher.update(revision.to_be_bytes());
    for (policy, document) in policies.iter().zip(documents) {
        hasher.update(policy.policy_id.as_bytes());
        hasher.update(policy.version.to_be_bytes());
        hasher.update(policy.binding_id.as_bytes());
        hasher.update(policy.binding_sequence.to_be_bytes());
        let json = serde_json::to_vec(document).map_err(|error| {
            Error::AccessUnavailable(format!(
                "access policy {} does not serialize: {error}",
                policy.policy_id
            ))
        })?;
        hasher.update((json.len() as u64).to_be_bytes());
        hasher.update(json);
    }
    let digest = hasher.finalize();
    let id = digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    Ok(Authority {
        id: format!("sha256:{id}"),
        revision,
    })
}

fn missing_version(policy: Uuid) -> Error {
    Error::AccessUnavailable(format!("access policy {policy} has no stored version"))
}

fn missing_document(policy: Uuid, version: i64) -> Error {
    Error::AccessUnavailable(format!(
        "access policy {policy} version {version} has no document"
    ))
}

fn invalid_stored_document(policy: Uuid, version: i64, error: PolicyError) -> Error {
    Error::AccessUnavailable(format!(
        "access policy {policy} version {version} is invalid: {error}"
    ))
}
