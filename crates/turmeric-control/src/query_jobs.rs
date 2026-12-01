//! Durable query jobs: the queue, leases, caps and cancellation behind async
//! insight queries (spec §8.3, §11). Runners in any number of processes share
//! this state, so every cap is enforced here, in Postgres.
//!
//! Every transition is one statement or one transaction:
//! - `enqueue_query_job` creates a `queued` job.
//! - `claim_query_job` leases one attempt. Under `QUERY_CLAIM_LOCK` it first
//!   recovers expired leases, then leases the oldest eligible job of the
//!   least-recently-served project that is under its cap, if the global cap
//!   has room. The lease carries a fresh token, `attempts` grows, and
//!   `ch_query_id` becomes the attempt's ClickHouse query id.
//! - `renew_query_lease` and `complete_query_job` are fenced: they apply only
//!   while the job is `running`, the lease token matches and the lease has not
//!   expired. Otherwise they fail with `Error::LeaseLost`.
//! - `cancel_query_job` is idempotent. Cancelling a running attempt, or letting
//!   its lease expire, moves its `ch_query_id` to `orphan_query_id` and sets
//!   `orphan_not_before`, the fence after which the orphan may be acknowledged.
//! - `next_orphan_query` and `acknowledge_orphan_query`: a runner kills each
//!   orphan in ClickHouse, then acknowledges it. An orphan is listed, and
//!   acknowledged, only once its fence has passed: `ORPHAN_FENCE` after its
//!   lease ended. That bounds a late start (spec §8.3). A job with an orphan
//!   is not leasable, so no attempt starts while its predecessor may still run.
//!
//! Waiting runners `LISTEN` on `QUERY_JOB_CHANNEL`. The channel carries no
//! payload, and lease expiry sends no notification, so runners also poll.

use std::io;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::postgres::{PgListener, PgRow};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::migrate::checksum;
use crate::*;

/// Advisory lock serializing lease grants, cap changes and cancellations.
/// Caps are counted under it, so concurrent claimers cannot overshoot them.
const QUERY_CLAIM_LOCK: i64 = 0x7475_726d_7175_6572;

pub const QUERY_JOB_CHANNEL: &str = "turmeric_query_jobs";
/// Leases one job may receive. When the last one expires, the job fails.
pub const MAX_QUERY_ATTEMPTS: i32 = 3;
/// Compact JSON bytes of an insight document.
pub const MAX_INSIGHT_BYTES: usize = 64 * 1024;
/// Compact JSON bytes of a result. A larger result fails the job.
pub const MAX_RESULT_BYTES: usize = 1024 * 1024;
pub const MIN_LEASE_TTL: Duration = Duration::from_secs(1);
pub const MAX_LEASE_TTL: Duration = Duration::from_secs(3600);
/// The `project_settings.max_concurrent_queries` a new project receives.
pub const DEFAULT_PROJECT_QUERY_CONCURRENCY: u32 = 4;
pub const MAX_PROJECT_QUERY_CONCURRENCY: u32 = 1000;
pub const MAX_GLOBAL_QUERY_CONCURRENCY: u32 = 10_000;
/// How long after an attempt's lease ended its orphan stays unacknowledgeable.
/// It covers the clock skew between Postgres and ClickHouse and the time from
/// a query's start check to its appearance in `system.processes`. The
/// migration that adds the fence uses the same value.
pub const ORPHAN_FENCE: Duration = Duration::from_secs(10);

const JOB_COLUMNS: &str = "id, project_id, principal, insight, spec_hash, state, attempts, \
     lease_owner, lease_expires_at, ch_query_id, orphan_query_id, orphan_not_before, result, error, \
     created_at, started_at, finished_at, updated_at";

/// A job that holds a cap slot: a live lease, or an orphan awaiting its kill.
const OCCUPYING: &str = "state = 'running' OR orphan_query_id IS NOT NULL";

/// The eligible job of the least-recently-served project under its cap: each
/// project's oldest queued job without an orphan, ordered by the project's
/// last lease grant (never served first), then by age.
const NEXT_CANDIDATE: &str = "
    WITH occupied AS (
        SELECT project_id, count(*) AS jobs FROM query_jobs
        WHERE state = 'running' OR orphan_query_id IS NOT NULL
        GROUP BY project_id
    ), heads AS (
        SELECT DISTINCT ON (q.project_id)
               q.id, q.project_id, q.created_at, s.max_concurrent_queries AS cap
        FROM query_jobs q
        JOIN project_settings s ON s.project_id = q.project_id
        WHERE q.state = 'queued' AND q.orphan_query_id IS NULL
        ORDER BY q.project_id, q.created_at, q.id
    )
    SELECT h.id, h.project_id
    FROM heads h
    LEFT JOIN occupied o ON o.project_id = h.project_id
    LEFT JOIN query_project_turns t ON t.project_id = h.project_id
    WHERE COALESCE(o.jobs, 0) < h.cap
    ORDER BY COALESCE(t.last_claim, 0), h.created_at, h.id
    LIMIT 1";

/// Lifecycle state, as stored in `query_jobs.state`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryJobState {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}

impl QueryJobState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    fn parse(value: &str) -> Result<Self> {
        Ok(match value {
            "queued" => Self::Queued,
            "running" => Self::Running,
            "succeeded" => Self::Succeeded,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            other => return Err(invalid(format!("database column state is {other:?}"))),
        })
    }
}

#[derive(Debug, Clone)]
pub struct NewQueryJob {
    pub project_id: Uuid,
    /// Who asked, as the API has authenticated it.
    pub principal: String,
    /// Stored as given; `spec_hash` covers its compact JSON.
    pub insight: Value,
}

/// A job as stored. The lease token is never included.
#[derive(Debug, Clone, PartialEq)]
pub struct QueryJob {
    pub id: Uuid,
    pub project_id: Uuid,
    pub principal: String,
    pub insight: Value,
    /// SHA-256 hex of the insight's compact JSON with sorted object keys.
    pub spec_hash: String,
    pub state: QueryJobState,
    /// Leases granted so far.
    pub attempts: u32,
    pub lease_owner: Option<String>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// ClickHouse query id of the latest attempt.
    pub ch_query_id: Option<String>,
    /// Query id of an abandoned attempt that may still run. While set, the job
    /// is not leasable and the attempt's slot is occupied.
    pub orphan_query_id: Option<String>,
    /// The orphan may be killed and acknowledged only from this time on.
    pub orphan_not_before: Option<DateTime<Utc>>,
    pub result: Option<Value>,
    /// An RFC 9457 problem document, set exactly when the job failed.
    pub error: Option<Value>,
    pub created_at: DateTime<Utc>,
    /// When the latest attempt was leased.
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

/// One leased attempt. Renewal and completion need its token, which only this
/// value holds. Not `Clone`: completing consumes it.
#[derive(Debug)]
pub struct QueryLease {
    pub job_id: Uuid,
    pub project_id: Uuid,
    /// The authenticated actor recorded when the job was enqueued.
    pub principal: String,
    pub attempt: u32,
    /// ClickHouse `query_id` the executor must send for this attempt.
    pub query_id: String,
    pub insight: Value,
    /// Who queued the job, in the `kind:id` form. The runner resolves that
    /// actor's effective access before it admits a result, so a result is
    /// never stored under an authority the client named.
    pub expires_at: DateTime<Utc>,
    pub owner: String,
    token: Uuid,
}

/// The ClickHouse query of an abandoned attempt. Kill `query_id`, then
/// acknowledge this value; until then no attempt of `job_id` is leased.
/// Listed, and so acknowledgeable, only once `ORPHAN_FENCE` has passed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrphanQuery {
    pub job_id: Uuid,
    pub project_id: Uuid,
    pub query_id: String,
}

/// An RFC 9457 problem stored as a failed job's `error`. `detail` must not
/// quote insight or result values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryProblem {
    pub code: &'static str,
    pub title: &'static str,
    pub status: u16,
    pub detail: String,
}

impl QueryProblem {
    pub fn new(
        code: &'static str,
        title: &'static str,
        status: u16,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            code,
            title,
            status,
            detail: detail.into(),
        }
    }

    fn lease_expired() -> Self {
        Self::new(
            "lease_expired",
            "Query lease expired",
            500,
            "the lease expired on every attempt of the job",
        )
    }

    fn result_too_large() -> Self {
        Self::new(
            "result_too_large",
            "Query result too large",
            422,
            format!("the result exceeds {MAX_RESULT_BYTES} bytes of JSON"),
        )
    }

    fn result_not_storable() -> Self {
        Self::new(
            "result_not_storable",
            "Query result not storable",
            422,
            "the result contains U+0000, which Postgres JSON cannot store",
        )
    }

    fn to_json(&self) -> Value {
        json!({
            "type": format!("urn:turmeric:query-job:{}", self.code),
            "title": self.title,
            "status": self.status,
            "detail": self.detail.replace('\0', "\u{FFFD}"),
            "code": self.code,
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueryOutcome {
    Succeeded(Value),
    Failed(QueryProblem),
}

impl Control {
    /// Creates a queued job. Fails with `NotFound("project")` for an unknown
    /// project, and with `Invalid` for a principal, insight or size the rules
    /// reject.
    pub async fn enqueue_query_job(&self, new: NewQueryJob) -> Result<QueryJob> {
        validate_text(&new.principal, "query job principal")?;
        if !new.insight.is_object() {
            return Err(invalid("query job insight must be a JSON object"));
        }
        if contains_nul(&new.insight) {
            return Err(invalid("query job insight must not contain U+0000"));
        }
        if !fits_within(&new.insight, MAX_INSIGHT_BYTES) {
            return Err(invalid(format!(
                "query job insight must be at most {MAX_INSIGHT_BYTES} bytes of JSON"
            )));
        }
        let spec_hash = checksum(&new.insight.to_string());
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(&format!(
            "INSERT INTO query_jobs (id, project_id, principal, insight, spec_hash, state)
             SELECT $1, p.id, $2, $3, $4, 'queued' FROM projects p WHERE p.id = $5
             RETURNING {JOB_COLUMNS}"
        ))
        .bind(Uuid::new_v4())
        .bind(&new.principal)
        .bind(&new.insight)
        .bind(&spec_hash)
        .bind(new.project_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::NotFound("project"))?;
        notify_query_jobs(&mut tx).await?;
        tx.commit().await?;
        job_from_row(&row)
    }

    /// Reads a job of `project_id`. A job of another project is `NotFound`.
    pub async fn query_job(&self, project_id: Uuid, job_id: Uuid) -> Result<QueryJob> {
        let row = sqlx::query(&format!(
            "SELECT {JOB_COLUMNS} FROM query_jobs WHERE id = $1 AND project_id = $2"
        ))
        .bind(job_id)
        .bind(project_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::NotFound("query job"))?;
        job_from_row(&row)
    }

    /// Cancels a queued or running job. Cancelling a cancelled job returns it
    /// unchanged. A succeeded or failed job is `Conflict`. Cancelling a running
    /// attempt moves its query id to `orphan_query_id`; its lease is dropped, so
    /// its renewals and completion fail with `LeaseLost`.
    pub async fn cancel_query_job(&self, project_id: Uuid, job_id: Uuid) -> Result<QueryJob> {
        let mut tx = self.pool.begin().await?;
        lock_claims(&mut tx).await?;
        let cancelled = sqlx::query(&format!(
            "UPDATE query_jobs SET
                 state = 'cancelled',
                 orphan_query_id = CASE WHEN state = 'running' THEN ch_query_id ELSE orphan_query_id END,
                 orphan_not_before = CASE WHEN state = 'running'
                     THEN greatest(lease_expires_at, now()) + make_interval(secs => $3)
                     ELSE orphan_not_before END,
                 lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
                 finished_at = now(), updated_at = now()
             WHERE id = $1 AND project_id = $2 AND state IN ('queued', 'running')
             RETURNING {JOB_COLUMNS}"
        ))
        .bind(job_id)
        .bind(project_id)
        .bind(self.orphan_fence.as_secs_f64())
        .fetch_optional(&mut *tx)
        .await?;
        let job = match cancelled {
            Some(row) => {
                notify_query_jobs(&mut tx).await?;
                job_from_row(&row)?
            }
            None => {
                let row = sqlx::query(&format!(
                    "SELECT {JOB_COLUMNS} FROM query_jobs WHERE id = $1 AND project_id = $2"
                ))
                .bind(job_id)
                .bind(project_id)
                .fetch_optional(&mut *tx)
                .await?
                .ok_or(Error::NotFound("query job"))?;
                let current = job_from_row(&row)?;
                if current.state != QueryJobState::Cancelled {
                    return Err(Error::Conflict(format!(
                        "query job is already {}",
                        current.state.as_str()
                    )));
                }
                current
            }
        };
        tx.commit().await?;
        Ok(job)
    }

    /// Leases the next attempt, or returns `None` when nothing is eligible:
    /// the queue is empty, the global cap or every waiting project's cap is
    /// full, or the waiting jobs still have orphans. `owner` names the runner.
    pub async fn claim_query_job(
        &self,
        owner: &str,
        lease_ttl: Duration,
    ) -> Result<Option<QueryLease>> {
        validate_text(owner, "query job lease owner")?;
        let ttl = lease_ttl_seconds(lease_ttl)?;
        let mut tx = self.pool.begin().await?;
        lock_claims(&mut tx).await?;
        if recover_expired_leases(&mut tx, self.orphan_fence).await? > 0 {
            notify_query_jobs(&mut tx).await?;
        }
        let lease = grant_lease(&mut tx, owner, ttl).await?;
        tx.commit().await?;
        Ok(lease)
    }

    /// Extends the lease to `lease_ttl` from now. Fails with `LeaseLost` once
    /// the job is no longer this attempt's or the lease has expired.
    pub async fn renew_query_lease(
        &self,
        lease: &mut QueryLease,
        lease_ttl: Duration,
    ) -> Result<()> {
        let ttl = lease_ttl_seconds(lease_ttl)?;
        let expires_at: DateTime<Utc> = sqlx::query_scalar(
            "UPDATE query_jobs SET lease_expires_at = now() + make_interval(secs => $3)
             WHERE id = $1 AND state = 'running' AND lease_token = $2 AND lease_expires_at > now()
             RETURNING lease_expires_at",
        )
        .bind(lease.job_id)
        .bind(lease.token)
        .bind(ttl)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(Error::LeaseLost)?;
        lease.expires_at = expires_at;
        Ok(())
    }

    /// Finishes the attempt and releases its slot. A success larger than
    /// `MAX_RESULT_BYTES` is recorded as a failed job with `result_too_large`.
    /// Fails with `LeaseLost` when the lease is no longer current; the result
    /// is then discarded. The lease is consumed either way.
    pub async fn complete_query_job(
        &self,
        lease: QueryLease,
        outcome: QueryOutcome,
    ) -> Result<QueryJob> {
        let stored = match outcome {
            QueryOutcome::Succeeded(result) => storable_result(result),
            QueryOutcome::Failed(problem) => Err(problem),
        };
        let (state, result, error) = match stored {
            Ok(result) => ("succeeded", Some(result), None),
            Err(problem) => ("failed", None, Some(problem.to_json())),
        };
        let mut tx = self.pool.begin().await?;
        // The same project-row lock the erasure result sweep takes, so a
        // completion and a sweep cannot both miss each other's write.
        sqlx::query("SELECT id FROM projects WHERE id = $1 FOR UPDATE")
            .bind(lease.project_id)
            .fetch_optional(&mut *tx)
            .await?;
        // A result this attempt computed while an erasure in this project was
        // updating has read rows that erasure then removed. The update refuses
        // that success. `updated_at` moves when the erasure changes phase.
        let invalidated = json!({
            "type": "urn:turmeric:query-job:result_invalidated",
            "title": "Unprocessable Entity",
            "status": 422,
            "code": "result_invalidated",
            "detail": "a person erasure removed data this result was computed from"
        });
        let row = sqlx::query(&format!(
            "UPDATE query_jobs AS q SET
                 state = CASE WHEN $3 = 'succeeded' AND EXISTS (
                     SELECT 1 FROM erasures e WHERE e.project_id = q.project_id
                       AND e.updated_at >= q.started_at
                 ) THEN 'failed' ELSE $3 END,
                 result = CASE WHEN $3 = 'succeeded' AND EXISTS (
                     SELECT 1 FROM erasures e WHERE e.project_id = q.project_id
                       AND e.updated_at >= q.started_at
                 ) THEN NULL ELSE $4 END,
                 error = CASE WHEN $3 = 'succeeded' AND EXISTS (
                     SELECT 1 FROM erasures e WHERE e.project_id = q.project_id
                       AND e.updated_at >= q.started_at
                 ) THEN $6 ELSE $5 END,
                 finished_at = now(), updated_at = now(),
                 lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL
             WHERE id = $1 AND state = 'running' AND lease_token = $2 AND lease_expires_at > now()
             RETURNING {JOB_COLUMNS}"
        ))
        .bind(lease.job_id)
        .bind(lease.token)
        .bind(state)
        .bind(result)
        .bind(error)
        .bind(invalidated)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(Error::LeaseLost)?;
        notify_query_jobs(&mut tx).await?;
        tx.commit().await?;
        job_from_row(&row)
    }

    /// The oldest orphaned query whose fence has passed: it may be killed and
    /// acknowledged.
    pub async fn next_orphan_query(&self) -> Result<Option<OrphanQuery>> {
        let Some(row) = sqlx::query(
            "SELECT id, project_id, orphan_query_id FROM query_jobs
             WHERE orphan_query_id IS NOT NULL AND orphan_not_before <= now()
             ORDER BY updated_at, id LIMIT 1",
        )
        .fetch_optional(&self.pool)
        .await?
        else {
            return Ok(None);
        };
        let query_id: Option<String> = row.try_get("orphan_query_id")?;
        Ok(Some(OrphanQuery {
            job_id: row.try_get("id")?,
            project_id: row.try_get("project_id")?,
            query_id: query_id.ok_or_else(|| invalid("orphan query id vanished"))?,
        }))
    }

    /// Records that the orphan's query is no longer running, once its fence has
    /// passed. Returns `true` when this call cleared the orphan. It returns
    /// `false` while the fence is open, and when the orphan was already cleared
    /// or replaced. Idempotent.
    pub async fn acknowledge_orphan_query(&self, orphan: &OrphanQuery) -> Result<bool> {
        let mut tx = self.pool.begin().await?;
        let cleared = sqlx::query(
            "UPDATE query_jobs
             SET orphan_query_id = NULL, orphan_not_before = NULL, updated_at = now()
             WHERE id = $1 AND orphan_query_id = $2 AND orphan_not_before <= now()",
        )
        .bind(orphan.job_id)
        .bind(&orphan.query_id)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        if cleared > 0 {
            notify_query_jobs(&mut tx).await?;
        }
        tx.commit().await?;
        Ok(cleared > 0)
    }

    /// A listener subscribed to `QUERY_JOB_CHANNEL`. Wait on it with a poll
    /// timeout: notifications are lost while its connection is down.
    pub async fn query_job_listener(&self) -> Result<PgListener> {
        let mut listener = PgListener::connect_with(&self.pool).await?;
        listener.listen(QUERY_JOB_CHANNEL).await?;
        Ok(listener)
    }

    /// The cap on leases and orphans across all projects.
    pub async fn global_query_concurrency(&self) -> Result<u32> {
        let value: i32 =
            sqlx::query_scalar("SELECT max_concurrent_queries FROM query_scheduler WHERE id = 1")
                .fetch_one(&self.pool)
                .await?;
        u32::try_from(value)
            .map_err(|_| invalid("database column max_concurrent_queries is negative"))
    }

    /// Changes the global cap. Lowering it never revokes a lease; it stops new
    /// grants until the count falls below it.
    pub async fn set_global_query_concurrency(&self, value: u32) -> Result<()> {
        if !(1..=MAX_GLOBAL_QUERY_CONCURRENCY).contains(&value) {
            return Err(invalid(format!(
                "global query concurrency must be between 1 and {MAX_GLOBAL_QUERY_CONCURRENCY}"
            )));
        }
        let mut tx = self.pool.begin().await?;
        lock_claims(&mut tx).await?;
        sqlx::query("UPDATE query_scheduler SET max_concurrent_queries = $1 WHERE id = 1")
            .bind(
                i32::try_from(value)
                    .map_err(|_| invalid("global query concurrency is too large"))?,
            )
            .execute(&mut *tx)
            .await?;
        notify_query_jobs(&mut tx).await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn lock_claims(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(QUERY_CLAIM_LOCK)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn notify_query_jobs(tx: &mut Transaction<'_, Postgres>) -> Result<()> {
    sqlx::query("SELECT pg_notify($1, '')")
        .bind(QUERY_JOB_CHANNEL)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

/// Expiry: the expired attempt's query id becomes the orphan. The job is queued
/// for another attempt, or failed once `MAX_QUERY_ATTEMPTS` have expired.
async fn recover_expired_leases(
    tx: &mut Transaction<'_, Postgres>,
    orphan_fence: Duration,
) -> Result<u64> {
    let problem = QueryProblem::lease_expired().to_json();
    let recovered = sqlx::query(
        "UPDATE query_jobs SET
             state = CASE WHEN attempts < $1 THEN 'queued' ELSE 'failed' END,
             orphan_query_id = ch_query_id,
             orphan_not_before = now() + make_interval(secs => $3),
             error = CASE WHEN attempts < $1 THEN NULL ELSE $2 END,
             finished_at = CASE WHEN attempts < $1 THEN NULL ELSE now() END,
             lease_owner = NULL, lease_token = NULL, lease_expires_at = NULL,
             updated_at = now()
         WHERE state = 'running' AND lease_expires_at <= now()",
    )
    .bind(MAX_QUERY_ATTEMPTS)
    .bind(problem)
    .bind(orphan_fence.as_secs_f64())
    .execute(&mut **tx)
    .await?;
    Ok(recovered.rows_affected())
}

async fn grant_lease(
    tx: &mut Transaction<'_, Postgres>,
    owner: &str,
    ttl_seconds: f64,
) -> Result<Option<QueryLease>> {
    let global_cap: i32 =
        sqlx::query_scalar("SELECT max_concurrent_queries FROM query_scheduler WHERE id = 1")
            .fetch_one(&mut **tx)
            .await?;
    let occupied: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM query_jobs WHERE {OCCUPYING}"
    ))
    .fetch_one(&mut **tx)
    .await?;
    if occupied >= i64::from(global_cap) {
        return Ok(None);
    }
    let Some(candidate) = sqlx::query(NEXT_CANDIDATE)
        .fetch_optional(&mut **tx)
        .await?
    else {
        return Ok(None);
    };
    let job_id: Uuid = candidate.try_get("id")?;
    let project_id: Uuid = candidate.try_get("project_id")?;
    let token = Uuid::new_v4();
    let query_id = format!("turmeric-{}", token.simple());
    let sequence: i64 = sqlx::query_scalar(
        "UPDATE query_scheduler SET claim_sequence = claim_sequence + 1
         WHERE id = 1 RETURNING claim_sequence",
    )
    .fetch_one(&mut **tx)
    .await?;
    sqlx::query(
        "INSERT INTO query_project_turns (project_id, last_claim) VALUES ($1, $2)
         ON CONFLICT (project_id) DO UPDATE SET last_claim = EXCLUDED.last_claim",
    )
    .bind(project_id)
    .bind(sequence)
    .execute(&mut **tx)
    .await?;
    let row = sqlx::query(&format!(
        "UPDATE query_jobs SET
             state = 'running', attempts = attempts + 1,
             lease_owner = $2, lease_token = $3,
             lease_expires_at = now() + make_interval(secs => $4),
             ch_query_id = $5, started_at = now(), updated_at = now()
         WHERE id = $1 AND state = 'queued' AND orphan_query_id IS NULL
         RETURNING {JOB_COLUMNS}"
    ))
    .bind(job_id)
    .bind(owner)
    .bind(token)
    .bind(ttl_seconds)
    .bind(&query_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| Error::Conflict("query job changed during claim".into()))?;
    let job = job_from_row(&row)?;
    Ok(Some(QueryLease {
        job_id,
        project_id,
        principal: job.principal,
        attempt: job.attempts,
        query_id,
        insight: job.insight,
        expires_at: job
            .lease_expires_at
            .ok_or_else(|| invalid("a leased query job has no expiry"))?,
        owner: owner.to_owned(),
        token,
    }))
}

fn job_from_row(row: &PgRow) -> Result<QueryJob> {
    let state: String = row.try_get("state")?;
    Ok(QueryJob {
        id: row.try_get("id")?,
        project_id: row.try_get("project_id")?,
        principal: row.try_get("principal")?,
        insight: row.try_get("insight")?,
        spec_hash: row.try_get("spec_hash")?,
        state: QueryJobState::parse(&state)?,
        attempts: u32_from(row, "attempts")?,
        lease_owner: row.try_get("lease_owner")?,
        lease_expires_at: row.try_get("lease_expires_at")?,
        ch_query_id: row.try_get("ch_query_id")?,
        orphan_query_id: row.try_get("orphan_query_id")?,
        orphan_not_before: row.try_get("orphan_not_before")?,
        result: row.try_get("result")?,
        error: row.try_get("error")?,
        created_at: row.try_get("created_at")?,
        started_at: row.try_get("started_at")?,
        finished_at: row.try_get("finished_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn validate_text(value: &str, field: &str) -> Result<()> {
    if value.trim().is_empty() || value.len() > 256 {
        return Err(invalid(format!("{field} must be 1 to 256 bytes")));
    }
    Ok(())
}

fn lease_ttl_seconds(ttl: Duration) -> Result<f64> {
    if !(MIN_LEASE_TTL..=MAX_LEASE_TTL).contains(&ttl) {
        return Err(invalid(format!(
            "query lease TTL must be between {} and {} seconds",
            MIN_LEASE_TTL.as_secs(),
            MAX_LEASE_TTL.as_secs()
        )));
    }
    Ok(ttl.as_secs_f64())
}

/// Writer that counts compact JSON bytes and stops at `remaining`, so a
/// too-large value is rejected without being serialized in full.
struct BoundedWriter {
    remaining: usize,
}

impl io::Write for BoundedWriter {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.remaining = self
            .remaining
            .checked_sub(buffer.len())
            .ok_or_else(|| io::Error::other("value exceeds the limit"))?;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn fits_within(value: &Value, limit: usize) -> bool {
    serde_json::to_writer(BoundedWriter { remaining: limit }, value).is_ok()
}

/// Postgres `jsonb` cannot store U+0000, in a string or in a key.
fn contains_nul(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains('\0'),
        Value::Array(items) => items.iter().any(contains_nul),
        Value::Object(map) => map
            .iter()
            .any(|(key, value)| key.contains('\0') || contains_nul(value)),
        _ => false,
    }
}

/// What a success stores: the result, or the problem that refuses it.
fn storable_result(result: Value) -> Result<Value, QueryProblem> {
    if !fits_within(&result, MAX_RESULT_BYTES) {
        Err(QueryProblem::result_too_large())
    } else if contains_nul(&result) {
        Err(QueryProblem::result_not_storable())
    } else {
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spec_hash_input_is_compact_json_with_sorted_keys() {
        let written = json!({"b": 1, "a": {"y": 2, "x": 3}});
        let reordered = json!({"a": {"x": 3, "y": 2}, "b": 1});
        assert_eq!(written.to_string(), r#"{"a":{"x":3,"y":2},"b":1}"#);
        assert_eq!(
            checksum(&written.to_string()),
            checksum(&reordered.to_string())
        );
    }

    #[test]
    fn size_limit_counts_compact_json_bytes() {
        // Two quote bytes around eight characters.
        let value = Value::String("a".repeat(8));
        assert!(fits_within(&value, 10));
        assert!(!fits_within(&value, 9));
    }

    #[test]
    fn lease_ttl_bounds_are_inclusive() {
        assert!(lease_ttl_seconds(MIN_LEASE_TTL).is_ok());
        assert!(lease_ttl_seconds(MAX_LEASE_TTL).is_ok());
        assert!(lease_ttl_seconds(MIN_LEASE_TTL - Duration::from_millis(1)).is_err());
        assert!(lease_ttl_seconds(MAX_LEASE_TTL + Duration::from_millis(1)).is_err());
    }

    #[test]
    fn problems_are_rfc9457_documents_with_a_code_urn() {
        let body = QueryProblem::result_too_large().to_json();
        assert_eq!(body["type"], "urn:turmeric:query-job:result_too_large");
        assert_eq!(body["status"], 422);
        assert_eq!(body["code"], "result_too_large");
    }
}
