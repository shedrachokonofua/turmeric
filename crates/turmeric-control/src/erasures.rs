//! Durable person-erasure requests (spec §9, §17).
//!
//! A request is `pending` until `delete_after`, then leased. The lease is the
//! same shape as a query job: one owner, a token, an expiry, and recovery of
//! an expired lease back to `pending` so another process resumes it. `phase`
//! is kept across that recovery. Replay keys are destroyed on the first lease,
//! before the window; event deletes run only once `delete_after` has passed;
//! identity mappings are removed last.
//!
//! Waiting runners `LISTEN` on [`ERASURE_CHANNEL`]. The channel carries no
//! payload, and a window opening sends no notification, so runners also poll.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::postgres::{PgListener, PgRow};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::*;

/// Advisory lock serializing erasure claims. Distinct from the query-job claim
/// lock and from the per-project identity lock.
const ERASURE_CLAIM_LOCK: i64 = 0x7475_726d_6572_6173;

pub const ERASURE_CHANNEL: &str = "turmeric_erasures";

/// Leases one request may receive before it fails.
pub const MAX_ERASURE_ATTEMPTS: i32 = 8;

const COLUMNS: &str = "id, project_id, principal, subject_kind, subject, state, phase, \
     resolved_ids, session_ids, counts, delete_after, attempts, lease_owner, \
     lease_expires_at, error, created_at, started_at, finished_at, updated_at";

/// Lifecycle of a request, as stored in `erasures.state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErasureState {
    Pending,
    Running,
    Done,
    Failed,
}

impl ErasureState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        Ok(match value {
            "pending" => Self::Pending,
            "running" => Self::Running,
            "done" => Self::Done,
            "failed" => Self::Failed,
            other => return Err(invalid(format!("database column state is {other:?}"))),
        })
    }
}

/// The step a resumed lease continues from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErasurePhase {
    Pending,
    ReplayKeys,
    Events,
    Identity,
    Done,
}

impl ErasurePhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::ReplayKeys => "replay_keys",
            Self::Events => "events",
            Self::Identity => "identity",
            Self::Done => "done",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        Ok(match value {
            "pending" => Self::Pending,
            "replay_keys" => Self::ReplayKeys,
            "events" => Self::Events,
            "identity" => Self::Identity,
            "done" => Self::Done,
            other => return Err(invalid(format!("database column phase is {other:?}"))),
        })
    }
}

/// Which identifier the caller named.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErasureSubjectKind {
    DistinctId,
    PersonId,
}

impl ErasureSubjectKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DistinctId => "distinct_id",
            Self::PersonId => "person_id",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        Ok(match value {
            "distinct_id" => Self::DistinctId,
            "person_id" => Self::PersonId,
            other => {
                return Err(invalid(format!(
                    "database column subject_kind is {other:?}"
                )));
            }
        })
    }
}

/// Closed progress object. Absent keys are zero; the status route returns these
/// names and no others.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ErasureCounts {
    pub distinct_ids: u32,
    pub sessions: u32,
    pub replay_keys: u32,
    pub events: u64,
    pub network: u64,
    pub errors: u64,
    pub vitals: u64,
    pub identity: u32,
    pub query_results: u32,
}

impl ErasureCounts {
    pub fn to_json(&self) -> Value {
        json!({
            "distinct_ids": self.distinct_ids,
            "sessions": self.sessions,
            "replay_keys": self.replay_keys,
            "events": self.events,
            "network": self.network,
            "errors": self.errors,
            "vitals": self.vitals,
            "identity": self.identity,
            "query_results": self.query_results,
        })
    }

    fn parse(value: &Value) -> Result<Self> {
        Ok(Self {
            distinct_ids: count(value, "distinct_ids")?,
            sessions: count(value, "sessions")?,
            replay_keys: count(value, "replay_keys")?,
            events: count_u64(value, "events")?,
            network: count_u64(value, "network")?,
            errors: count_u64(value, "errors")?,
            vitals: count_u64(value, "vitals")?,
            identity: count(value, "identity")?,
            query_results: count(value, "query_results")?,
        })
    }
}

fn count(value: &Value, key: &str) -> Result<u32> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Number(number)) => number
            .as_u64()
            .and_then(|number| u32::try_from(number).ok())
            .ok_or_else(|| invalid(format!("erasure count {key} is out of range"))),
        _ => Err(invalid(format!("erasure count {key} is not a number"))),
    }
}

fn count_u64(value: &Value, key: &str) -> Result<u64> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(0),
        Some(Value::Number(number)) => number
            .as_u64()
            .ok_or_else(|| invalid(format!("erasure count {key} is out of range"))),
        _ => Err(invalid(format!("erasure count {key} is not a number"))),
    }
}

/// A request as stored. The lease token is never included.
#[derive(Debug, Clone, PartialEq)]
pub struct Erasure {
    pub id: Uuid,
    pub project_id: Uuid,
    pub principal: String,
    pub subject_kind: ErasureSubjectKind,
    pub subject: String,
    pub state: ErasureState,
    pub phase: ErasurePhase,
    pub resolved_ids: Vec<String>,
    pub session_ids: Vec<String>,
    pub counts: ErasureCounts,
    pub delete_after: DateTime<Utc>,
    pub attempts: u32,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

/// One leased attempt. Progress updates and completion need its token.
#[derive(Debug)]
pub struct ErasureLease {
    pub id: Uuid,
    pub project_id: Uuid,
    pub subject: String,
    pub phase: ErasurePhase,
    pub resolved_ids: Vec<String>,
    pub session_ids: Vec<String>,
    pub counts: ErasureCounts,
    pub delete_after: DateTime<Utc>,
    token: Uuid,
}

/// What `POST` asks to record.
pub struct NewErasure {
    pub project_id: Uuid,
    pub principal: String,
    pub subject_kind: ErasureSubjectKind,
    pub subject: String,
    /// When event deletes may start. Replay keys are destroyed before this.
    pub delete_after: DateTime<Utc>,
}

const SUBJECT_MAX: usize = 4096;

fn validate_subject(subject: &str) -> Result<()> {
    if subject.is_empty() || subject.len() > SUBJECT_MAX || subject.contains('\0') {
        return Err(invalid(format!(
            "erasure subject must be 1 to {SUBJECT_MAX} bytes and contain no NUL"
        )));
    }
    Ok(())
}

/// Lowercase SHA-256 hex of the subject. The live-request unique index uses
/// this instead of the subject so a btree entry stays inside its 2704-byte
/// limit for any accepted identifier.
fn subject_digest(subject: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for byte in Sha256::digest(subject.as_bytes()) {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 15)]));
    }
    out
}

impl Control {
    /// Records a request and its audit row in one transaction. A live request
    /// for the same subject is returned instead of inserting another; `created`
    /// says which happened.
    pub async fn create_erasure(&self, new: NewErasure, actor: &Actor) -> Result<(Erasure, bool)> {
        validate_text(&new.principal, "principal")?;
        validate_subject(&new.subject)?;
        let mut tx = self.pool.begin().await?;
        let org = project_org(&mut tx, new.project_id).await?;
        if let Some(existing) = live_erasure(&mut tx, &new).await? {
            tx.commit().await?;
            return Ok((existing, false));
        }
        // A concurrent POST can win the insert. `ON CONFLICT DO NOTHING`
        // avoids the aborted transaction a caught unique violation leaves, so
        // the live request can be read and returned. If the conflicting
        // request finished between the conflict and the read, insert again.
        for _ in 0..3 {
            let id = Uuid::new_v4();
            let inserted: Option<Uuid> = sqlx::query_scalar(
                "INSERT INTO erasures
                     (id, project_id, principal, subject_kind, subject, subject_digest,
                      state, phase, delete_after)
                 VALUES ($1, $2, $3, $4, $5, $6, 'pending', 'pending', $7)
                 ON CONFLICT (project_id, subject_kind, subject_digest)
                     WHERE state IN ('pending', 'running')
                 DO NOTHING
                 RETURNING id",
            )
            .bind(id)
            .bind(new.project_id)
            .bind(&new.principal)
            .bind(new.subject_kind.as_str())
            .bind(&new.subject)
            .bind(subject_digest(&new.subject))
            .bind(new.delete_after)
            .fetch_optional(&mut *tx)
            .await?;
            if inserted.is_none() {
                if let Some(existing) = live_erasure(&mut tx, &new).await? {
                    tx.commit().await?;
                    return Ok((existing, false));
                }
                continue;
            }
            emit(
                &mut tx,
                AuditEvent {
                    org,
                    project: Some(new.project_id),
                    actor: actor.clone(),
                    resource_id: id,
                    details: AuditDetails::ErasureRequested {
                        subject_kind: new.subject_kind.as_str(),
                    },
                },
            )
            .await?;
            notify_erasures(&mut tx).await?;
            let erasure = read_in_tx(&mut tx, new.project_id, id).await?;
            tx.commit().await?;
            return Ok((erasure, true));
        }
        Err(Error::Conflict(
            "a live erasure request appeared concurrently".into(),
        ))
    }

    /// One project's request. Cross-project ids are not found.
    pub async fn erasure(&self, project: Uuid, id: Uuid) -> Result<Erasure> {
        let row = sqlx::query(&format!(
            "SELECT {COLUMNS} FROM erasures WHERE project_id = $1 AND id = $2"
        ))
        .bind(project)
        .bind(id)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| erasure_from_row(&row))
            .transpose()?
            .ok_or(Error::NotFound("erasure"))
    }

    /// Leases the oldest due request: a `pending` row whose `delete_after` has
    /// passed, or a `running` row already in `events` whose window has passed
    /// (its replay keys are done and it was waiting). An expired lease is
    /// returned to `pending` first, keeping its phase once replay keys have
    /// started, and failed once [`MAX_ERASURE_ATTEMPTS`] have expired.
    pub async fn claim_erasure(&self, owner: &str, ttl: Duration) -> Result<Option<ErasureLease>> {
        validate_text(owner, "lease owner")?;
        let ttl_seconds = lease_ttl_seconds(ttl)?;
        let mut tx = self.pool.begin().await?;
        lock_claims(&mut tx).await?;
        recover_expired(&mut tx).await?;
        let lease = grant(&mut tx, owner, ttl_seconds).await?;
        if lease.is_some() {
            notify_erasures(&mut tx).await?;
        }
        tx.commit().await?;
        Ok(lease)
    }

    /// Records phase and counts and extends the lease, without rewriting the
    /// discovered id and session arrays. The runner calls this after every
    /// shred and table delete; rewriting those arrays per step is quadratic
    /// in the number of sessions a project can create.
    pub async fn save_erasure_counts(
        &self,
        lease: &ErasureLease,
        phase: ErasurePhase,
        counts: &ErasureCounts,
        ttl: Duration,
    ) -> Result<()> {
        if !matches!(
            phase,
            ErasurePhase::ReplayKeys | ErasurePhase::Events | ErasurePhase::Identity
        ) {
            return Err(invalid("erasure progress phase must be a running phase"));
        }
        let ttl_seconds = lease_ttl_seconds(ttl)?;
        let updated = sqlx::query(
            "UPDATE erasures SET
                 phase = $3, counts = $4,
                 lease_expires_at = now() + make_interval(secs => $5),
                 updated_at = now()
             WHERE id = $1 AND state = 'running' AND lease_token = $2
               AND lease_expires_at > now()",
        )
        .bind(lease.id)
        .bind(lease.token)
        .bind(phase.as_str())
        .bind(counts.to_json())
        .bind(ttl_seconds)
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(Error::LeaseLost);
        }
        Ok(())
    }

    /// Records discovered ids, sessions and counts and moves `phase`, still
    /// under the same lease. A lost lease changes nothing.
    pub async fn save_erasure_progress(
        &self,
        lease: &ErasureLease,
        phase: ErasurePhase,
        resolved_ids: &[String],
        session_ids: &[String],
        counts: &ErasureCounts,
    ) -> Result<()> {
        if !matches!(
            phase,
            ErasurePhase::ReplayKeys | ErasurePhase::Events | ErasurePhase::Identity
        ) {
            return Err(invalid("erasure progress phase must be a running phase"));
        }
        let updated = sqlx::query(
            "UPDATE erasures SET
                 phase = $3, resolved_ids = $4, session_ids = $5, counts = $6,
                 updated_at = now()
             WHERE id = $1 AND state = 'running' AND lease_token = $2
               AND lease_expires_at > now()",
        )
        .bind(lease.id)
        .bind(lease.token)
        .bind(phase.as_str())
        .bind(resolved_ids)
        .bind(session_ids)
        .bind(counts.to_json())
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(Error::LeaseLost);
        }
        Ok(())
    }

    /// Marks the request done. The lease must still be held.
    pub async fn complete_erasure(
        &self,
        lease: &ErasureLease,
        counts: &ErasureCounts,
    ) -> Result<()> {
        let mut tx = self.pool.begin().await?;
        let updated = sqlx::query(
            "UPDATE erasures SET
                 state = 'done', phase = 'done', counts = $3,
                 lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
                 finished_at = now(), updated_at = now()
             WHERE id = $1 AND state = 'running' AND lease_token = $2
               AND lease_expires_at > now()",
        )
        .bind(lease.id)
        .bind(lease.token)
        .bind(counts.to_json())
        .execute(&mut *tx)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(Error::LeaseLost);
        }
        notify_erasures(&mut tx).await?;
        tx.commit().await?;
        Ok(())
    }

    /// Returns a held lease to `pending` without failing it. Used when replay
    /// keys are gone and the event-delete window has not opened. The phase is
    /// kept, so the next claim waits for `delete_after` and does not shred again.
    pub async fn release_erasure(&self, lease: &ErasureLease) -> Result<()> {
        let updated = sqlx::query(
            "UPDATE erasures SET
                 state = 'pending',
                 lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
                 updated_at = now()
             WHERE id = $1 AND state = 'running' AND lease_token = $2
               AND lease_expires_at > now()",
        )
        .bind(lease.id)
        .bind(lease.token)
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() == 0 {
            return Err(Error::LeaseLost);
        }
        Ok(())
    }

    /// A listener subscribed to [`ERASURE_CHANNEL`].
    pub async fn erasure_listener(&self) -> Result<PgListener> {
        let mut listener = PgListener::connect_with(&self.pool).await?;
        listener.listen(ERASURE_CHANNEL).await?;
        Ok(listener)
    }

    /// Drops persisted successful query results for one project.
    ///
    /// Item 147 owns the upcoming result cache. Until it lands, the only
    /// persisted successful result is `query_jobs.result`. Erasure nulls those
    /// rows and moves the jobs to `failed` with `result_invalidated`, so a
    /// later read cannot return the erased person's rows from a job that
    /// already succeeded. Returns how many succeeded results were dropped.
    ///
    /// The project row is locked first, which is the same lock
    /// `complete_query_job` takes before it commits a success. A completion
    /// that has staged `succeeded` but not committed blocks this sweep, and
    /// then the sweep sees its committed row; a completion that starts after
    /// the sweep waits on the lock and then sees the erasure's moved
    /// `updated_at`.
    pub async fn invalidate_project_query_results(&self, project: Uuid) -> Result<u64> {
        let problem = json!({
            "type": "urn:turmeric:query-job:result_invalidated",
            "title": "Unprocessable Entity",
            "status": 422,
            "code": "result_invalidated",
            "detail": "a person erasure removed data this result was computed from"
        });
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT id FROM projects WHERE id = $1 FOR UPDATE")
            .bind(project)
            .fetch_optional(&mut *tx)
            .await?;
        let updated = sqlx::query(
            "UPDATE query_jobs SET
                 state = 'failed', result = NULL, error = $2,
                 finished_at = COALESCE(finished_at, now()), updated_at = now()
             WHERE project_id = $1 AND state = 'succeeded'",
        )
        .bind(project)
        .bind(problem)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(updated.rows_affected())
    }
}

async fn live_erasure(
    tx: &mut Transaction<'_, Postgres>,
    new: &NewErasure,
) -> Result<Option<Erasure>> {
    let row = sqlx::query(&format!(
        "SELECT {COLUMNS} FROM erasures
         WHERE project_id = $1 AND subject_kind = $2 AND subject = $3
           AND state IN ('pending', 'running')
         ORDER BY created_at LIMIT 1"
    ))
    .bind(new.project_id)
    .bind(new.subject_kind.as_str())
    .bind(&new.subject)
    .fetch_optional(&mut **tx)
    .await?;
    row.map(|row| erasure_from_row(&row)).transpose()
}

async fn read_in_tx(
    tx: &mut Transaction<'_, Postgres>,
    project: Uuid,
    id: Uuid,
) -> Result<Erasure> {
    let row = sqlx::query(&format!(
        "SELECT {COLUMNS} FROM erasures WHERE project_id = $1 AND id = $2"
    ))
    .bind(project)
    .bind(id)
    .fetch_one(&mut **tx)
    .await?;
    erasure_from_row(&row)
}

async fn lock_claims(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(ERASURE_CLAIM_LOCK)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn notify_erasures(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query("SELECT pg_notify($1, '')")
        .bind(ERASURE_CHANNEL)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// An expired running lease returns to pending. A later phase is kept, so the
/// next claim resumes instead of rediscovering identity. The last expired
/// attempt fails the request.
async fn recover_expired(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query(
        "UPDATE erasures SET
             state = CASE WHEN attempts < $1 THEN 'pending' ELSE 'failed' END,
             error = CASE WHEN attempts < $1 THEN NULL ELSE 'lease expired' END,
             finished_at = CASE WHEN attempts < $1 THEN NULL ELSE now() END,
             lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
             updated_at = now()
         WHERE state = 'running' AND lease_expires_at <= now()",
    )
    .bind(MAX_ERASURE_ATTEMPTS)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

async fn grant(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    ttl_seconds: f64,
) -> Result<Option<ErasureLease>> {
    // Not-yet-started rows are claimable immediately so replay keys die before
    // the window. A recovered later phase stays pending until delete_after.
    // Due rows sort first, so an open event-delete window is not starved by a
    // brand-new request.
    let Some(row) = sqlx::query(&format!(
        "SELECT {COLUMNS} FROM erasures
         WHERE state = 'pending'
           AND (phase IN ('pending', 'replay_keys') OR delete_after <= now())
         ORDER BY
             CASE WHEN delete_after <= now() THEN 0 ELSE 1 END,
             delete_after, created_at, id
         LIMIT 1
         FOR UPDATE SKIP LOCKED"
    ))
    .fetch_optional(&mut **tx)
    .await?
    else {
        return Ok(None);
    };
    let current = erasure_from_row(&row)?;
    let token = Uuid::new_v4();
    let phase = match current.phase {
        ErasurePhase::Pending => ErasurePhase::ReplayKeys,
        other => other,
    };
    let updated = sqlx::query(&format!(
        "UPDATE erasures SET
             state = 'running', phase = $2, attempts = attempts + 1,
             lease_owner = $3, lease_token = $4,
             lease_expires_at = now() + make_interval(secs => $5),
             started_at = COALESCE(started_at, now()), updated_at = now()
         WHERE id = $1 AND state = 'pending'
         RETURNING {COLUMNS}"
    ))
    .bind(current.id)
    .bind(phase.as_str())
    .bind(owner)
    .bind(token)
    .bind(ttl_seconds)
    .fetch_optional(&mut **tx)
    .await?;
    let Some(updated) = updated else {
        return Ok(None);
    };
    let erasure = erasure_from_row(&updated)?;
    Ok(Some(ErasureLease {
        id: erasure.id,
        project_id: erasure.project_id,
        subject: erasure.subject,
        phase: erasure.phase,
        resolved_ids: erasure.resolved_ids,
        session_ids: erasure.session_ids,
        counts: erasure.counts,
        delete_after: erasure.delete_after,
        token,
    }))
}

fn erasure_from_row(row: &PgRow) -> Result<Erasure> {
    let state: String = row.try_get("state")?;
    let phase: String = row.try_get("phase")?;
    let subject_kind: String = row.try_get("subject_kind")?;
    let counts: Value = row.try_get("counts")?;
    Ok(Erasure {
        id: row.try_get("id")?,
        project_id: row.try_get("project_id")?,
        principal: row.try_get("principal")?,
        subject_kind: ErasureSubjectKind::parse(&subject_kind)?,
        subject: row.try_get("subject")?,
        state: ErasureState::parse(&state)?,
        phase: ErasurePhase::parse(&phase)?,
        resolved_ids: row.try_get("resolved_ids")?,
        session_ids: row.try_get("session_ids")?,
        counts: ErasureCounts::parse(&counts)?,
        delete_after: row.try_get("delete_after")?,
        attempts: u32_from(row, "attempts")?,
        lease_owner: row.try_get("lease_owner")?,
        lease_expires_at: row.try_get("lease_expires_at")?,
        error: row.try_get("error")?,
        created_at: row.try_get("created_at")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn validate_text(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() || value.len() > 256 || value.contains('\0') {
        return Err(invalid(format!("{field} must be 1 to 256 bytes")));
    }
    Ok(())
}

fn lease_ttl_seconds(ttl: Duration) -> Result<f64> {
    if !(Duration::from_secs(1)..=Duration::from_secs(3600)).contains(&ttl) {
        return Err(invalid(
            "erasure lease TTL must be between 1 and 3600 seconds",
        ));
    }
    Ok(ttl.as_secs_f64())
}
