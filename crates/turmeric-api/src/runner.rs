//! The query-job executor (spec §8.3, §11).
//!
//! It runs inside the API role. That process already holds the mounted
//! project-reader factory and the writer client; a separate worker would be a
//! second credential consumer, and the ingest worker has no readers. The
//! reader profile is `readonly = 1`, so `KILL QUERY` is issued by the writer,
//! the same way schema migration kills a statement it no longer owns.
//!
//! Every attempt goes through `compile_resolved` and then `Compiled::execute`.
//! The runner does not match on insight kind. Definition versions stay inside
//! that path (`FINAL` selects the latest); the stored result is the
//! `QueryResult` alone.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::{Notify, watch};
use turmeric_chaccess::ReaderFactory;
use turmeric_control::{Control, Error, QueryJob, QueryLease, QueryOutcome, QueryProblem};
use turmeric_query::{CompileContext, Insight, ResolveError, compile_resolved};
use turmeric_telemetry::Metrics;
use uuid::Uuid;

/// Lease length for an attempt. Renewal happens at half of this, so one
/// missed heartbeat still leaves the lease valid.
pub const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(30);
/// How often a runner with nothing to do looks again. Notifications are not
/// delivered while the listener is down, so this is the recovery bound.
pub const POLL_INTERVAL: Duration = Duration::from_secs(2);
/// Server-side cap sent with every attempt. The reader profile's
/// `max_execution_time` is the same value; sending it here bounds a query
/// that reaches ClickHouse after its lease was already lost.
pub const MAX_EXECUTION_TIME_SECS: u64 = turmeric_chaccess::MAX_EXECUTION_TIME_SECS;
/// How long a kill is retried. A query can still be in flight when the first
/// `KILL QUERY` runs.
const KILL_ATTEMPTS: u32 = 20;
const KILL_INTERVAL: Duration = Duration::from_millis(100);

/// What one API process needs to execute jobs.
pub struct Runner {
    control: Control,
    /// Writer/admin client. Used only to kill a query by id and to read
    /// `system.processes` / `system.query_log`. Never used to read project data.
    writer: clickhouse::Client,
    readers: ReaderFactory,
    metrics: Metrics,
    /// Name stored as `lease_owner`. Not a secret and not a metric label.
    owner: String,
    lease_ttl: Duration,
}

/// One running attempt, addressed by the id ClickHouse was given.
struct Inflight {
    query_id: String,
    started: DateTime<Utc>,
    created: DateTime<Utc>,
    /// Set when this process is shutting down. The attempt then kills its
    /// query and leaves the lease for recovery instead of completing it.
    shutdown: Arc<Notify>,
}

impl Runner {
    /// `owner` is the lease owner, 1 to 256 bytes. `readers` is the mounted
    /// factory; a project missing from it fails its job closed.
    pub fn new(
        control: Control,
        writer: clickhouse::Client,
        readers: ReaderFactory,
        metrics: Metrics,
        owner: impl Into<String>,
        lease_ttl: Duration,
    ) -> Self {
        Self {
            control,
            writer,
            readers,
            metrics,
            owner: owner.into(),
            lease_ttl,
        }
    }

    /// Claim and run until `shutdown` resolves, then kill every query this
    /// process still has in flight. Those attempts are not completed: the
    /// next claim recovers an expired lease, and a kill here is what stops
    /// the query during that window.
    pub async fn run(self, shutdown: impl Future<Output = ()> + Send) {
        let (stop_tx, stop_rx) = watch::channel(false);
        let running = Arc::new(tokio::sync::Mutex::new(Vec::<Inflight>::new()));
        let runner = Arc::new(self);
        let loop_runner = Arc::clone(&runner);
        let loop_running = Arc::clone(&running);
        let worker = tokio::spawn(async move {
            loop_runner.serve(stop_rx, loop_running).await;
        });
        shutdown.await;
        let _ = stop_tx.send(true);
        let _ = worker.await;
        let inflight: Vec<Inflight> = std::mem::take(&mut *running.lock().await);
        for row in &inflight {
            row.shutdown.notify_waiters();
        }
        for row in inflight {
            runner.kill(&row.query_id).await;
        }
    }

    async fn serve(
        self: Arc<Self>,
        mut stop: watch::Receiver<bool>,
        running: Arc<tokio::sync::Mutex<Vec<Inflight>>>,
    ) {
        let mut listener = self.control.query_job_listener().await.ok();
        loop {
            if *stop.borrow() {
                return;
            }
            if let Err(error) = self.drain_orphans().await {
                tracing::warn!(error = %error, "query runner: orphan kill failed");
            }
            if *stop.borrow() {
                return;
            }
            match self.control.claim_query_job(&self.owner, self.lease_ttl).await {
                Ok(Some(lease)) => {
                    let created = self.created_at(lease.project_id, lease.job_id).await;
                    let shutdown = Arc::new(Notify::new());
                    running.lock().await.push(Inflight {
                        query_id: lease.query_id.clone(),
                        started: Utc::now(),
                        created,
                        shutdown: Arc::clone(&shutdown),
                    });
                    let runner = Arc::clone(&self);
                    let table = Arc::clone(&running);
                    tokio::spawn(async move {
                        let query_id = lease.query_id.clone();
                        runner.execute_attempt(lease, shutdown, None).await;
                        table.lock().await.retain(|row| row.query_id != query_id);
                    });
                }
                Ok(None) => self.idle(&mut listener, &mut stop).await,
                Err(error) => {
                    tracing::warn!(error = %error, "query runner: claim failed");
                    self.idle(&mut None, &mut stop).await;
                }
            }
        }
    }

    async fn idle(
        &self,
        listener: &mut Option<sqlx::postgres::PgListener>,
        stop: &mut watch::Receiver<bool>,
    ) {
        let notified = async {
            if let Some(listener) = listener.as_mut() {
                let _ = listener.recv().await;
            } else {
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        };
        tokio::select! {
            () = stop.changed() => {}
            () = notified => {}
            () = tokio::time::sleep(POLL_INTERVAL) => {}
        }
    }

    /// Kill every orphan, then acknowledge it. A job with an orphan is not
    /// leasable, so this runs before the next claim.
    async fn drain_orphans(&self) -> Result<(), Error> {
        while let Some(orphan) = self.control.next_orphan_query().await? {
            self.kill(&orphan.query_id).await;
            self.control.acknowledge_orphan_query(&orphan).await?;
            self.metrics.record_query_cancelled();
        }
        Ok(())
    }

    /// `KILL QUERY WHERE query_id = '<id>' SYNC`, retried so a request still
    /// in flight is caught. The id is `turmeric-` plus 32 hex digits, the
    /// form a lease grant writes, so it is safe to interpolate.
    pub async fn kill(&self, query_id: &str) {
        if !valid_query_id(query_id) {
            tracing::warn!("query runner: refused to kill a query id that is not a lease id");
            return;
        }
        let statement = format!("KILL QUERY WHERE query_id = '{query_id}' SYNC");
        for _ in 0..KILL_ATTEMPTS {
            let _ = tokio::time::timeout(
                Duration::from_secs(1),
                self.writer.query(&statement).execute(),
            )
            .await;
            if !self.query_running(query_id).await {
                return;
            }
            tokio::time::sleep(KILL_INTERVAL).await;
        }
    }
    async fn query_running(&self, query_id: &str) -> bool {
        #[derive(Deserialize, clickhouse::Row)]
        struct Present {
            present: u8,
        }
        let Ok(row) = self
            .writer
            .query(
                "SELECT toUInt8(count() > 0) AS present FROM system.processes WHERE query_id = {id:String}",
            )
            .with_setting("param_id", query_id)
            .fetch_optional::<Present>()
            .await
        else {
            // An unreadable process list is treated as still running, so the
            // kill is retried rather than acknowledged early.
            return true;
        };
        row.is_some_and(|row| row.present == 1)
    }

    async fn execute_attempt(
        &self,
        mut lease: QueryLease,
        shutdown: Arc<Notify>,
        reader: Option<clickhouse::Client>,
    ) {
        let span = tracing::info_span!("query.job", outcome = tracing::field::Empty);
        let _entered = span.enter();
        let created = self.created_at(lease.project_id, lease.job_id).await;
        let started = Utc::now();
        let query_id = lease.query_id.clone();
        let end = self.run_attempt(&mut lease, &shutdown, reader).await;
        let ran = (Utc::now() - started).to_std().unwrap_or(Duration::ZERO);
        let queued = (started - created).to_std().unwrap_or(Duration::ZERO);
        match end {
            AttemptEnd::Shutdown => {
                // The lease stays running. Recovery moves the query id to the
                // orphan and the next loop kills whatever this kill missed.
                self.kill(&query_id).await;
                span.record("outcome", "cancelled");
                self.metrics.record_query_job("cancelled", queued, ran, 0);
                self.metrics.record_query_cancelled();
            }
            AttemptEnd::Lost => {
                self.kill(&query_id).await;
                span.record("outcome", "lease_lost");
                self.metrics.record_query_job("lease_lost", queued, ran, 0);
                self.metrics.record_query_cancelled();
            }
            AttemptEnd::Finished(finished) => {
                let rows = finished.rows_read;
                let label = finished.label();
                match self.control.complete_query_job(lease, finished.outcome).await {
                    Ok(_) => {
                        span.record("outcome", label);
                        self.metrics.record_query_job(label, queued, ran, rows);
                        if label == "cancelled" {
                            self.metrics.record_query_cancelled();
                        }
                    }
                    Err(Error::LeaseLost) => {
                        span.record("outcome", "lease_lost");
                        self.metrics.record_query_job("lease_lost", queued, ran, rows);
                        self.metrics.record_query_cancelled();
                        self.kill(&query_id).await;
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "query runner: completion failed");
                    }
                }
            }
        }
    }

    async fn run_attempt(
        &self,
        lease: &mut QueryLease,
        shutdown: &Notify,
        reader: Option<clickhouse::Client>,
    ) -> AttemptEnd {
        let mut renew_at = tokio::time::interval(heartbeat(self.lease_ttl));
        renew_at.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        renew_at.tick().await;
        let work = self.attempt(lease, reader);
        tokio::pin!(work);
        loop {
            tokio::select! {
                biased;
                () = shutdown.notified() => return AttemptEnd::Shutdown,
                result = &mut work => return result,
                _ = renew_at.tick() => {
                    if self.control.renew_query_lease(lease, self.lease_ttl).await.is_err() {
                        return AttemptEnd::Lost;
                    }
                }
            }
        }
    }

    /// Compile, then execute. A lease that is already gone before the query
    /// is sent returns [`AttemptEnd::Lost`] and never contacts ClickHouse, so
    /// a cancellation that won the race cannot leave a live query behind.
    async fn attempt(
        &self,
        lease: &mut QueryLease,
        reader_override: Option<clickhouse::Client>,
    ) -> AttemptEnd {
        if self
            .control
            .renew_query_lease(lease, self.lease_ttl)
            .await
            .is_err()
        {
            return AttemptEnd::Lost;
        }
        let Some(project) = self.project(lease.project_id).await else {
            return self.fail(problem(
                "project_missing",
                "Project missing",
                404,
                "the project no longer exists",
            ));
        };
        let reader = match reader_override {
            Some(reader) => reader,
            None => match self.readers.reader(&project.ch_project_id) {
                Ok(reader) => reader,
                Err(_) => {
                    return self.fail(problem(
                        "reader_unavailable",
                        "Project reader unavailable",
                        500,
                        "no read-only credential is mounted for the project",
                    ));
                }
            },
        };
        let insight: Insight = match serde_json::from_value(lease.insight.clone()) {
            Ok(insight) => insight,
            Err(_) => {
                return self.fail(problem(
                    "invalid_insight",
                    "Invalid insight",
                    400,
                    "the stored insight is not the spec",
                ));
            }
        };
        let now = Utc::now();
        let context = CompileContext {
            project_id: &project.ch_project_id,
            timezone: &project.timezone,
            now,
        };
        let compiled = match compile_resolved(&reader, &insight, context).await {
            Ok(compiled) => compiled,
            Err(error) => return self.fail(resolve_problem(error)),
        };
        // Resolution reads the mirrors. Re-check before the insight query so
        // a cancellation during that read still wins.
        if self
            .control
            .renew_query_lease(lease, self.lease_ttl)
            .await
            .is_err()
        {
            return AttemptEnd::Lost;
        }
        let query_id = lease.query_id.clone();
        let executed = compiled
            .execute(&reader, Some(query_id.as_str()), Some(MAX_EXECUTION_TIME_SECS))
            .await;
        let rows = self.rows_read(&query_id).await;
        match executed {
            Ok(result) => {
                let outcome = match serde_json::to_value(&result) {
                    Ok(value) => QueryOutcome::Succeeded(value),
                    Err(_) => QueryOutcome::Failed(problem(
                        "result_not_storable",
                        "Query result not storable",
                        422,
                        "the result could not be encoded as JSON",
                    )),
                };
                AttemptEnd::Finished(Finished {
                    outcome,
                    rows_read: rows,
                    cancelled: false,
                })
            }
            Err(error) => {
                let text = error.to_string();
                let (problem, cancelled) = classify_clickhouse(&text);
                AttemptEnd::Finished(Finished {
                    outcome: QueryOutcome::Failed(problem),
                    rows_read: rows,
                    cancelled,
                })
            }
        }
    }

    fn fail(&self, problem: QueryProblem) -> AttemptEnd {
        AttemptEnd::Finished(Finished {
            outcome: QueryOutcome::Failed(problem),
            rows_read: 0,
            cancelled: false,
        })
    }

    async fn project(&self, project_id: Uuid) -> Option<ProjectContext> {
        let details = self.control.read_project(project_id).await.ok()?;
        Some(ProjectContext {
            ch_project_id: details.project.ch_project_id,
            timezone: details.settings.timezone,
        })
    }

    async fn created_at(&self, project_id: Uuid, job_id: Uuid) -> DateTime<Utc> {
        self.control
            .query_job(project_id, job_id)
            .await
            .map(|job| job.created_at)
            .unwrap_or_else(|_| Utc::now())
    }

    async fn rows_read(&self, query_id: &str) -> u64 {
        #[derive(Deserialize, clickhouse::Row)]
        struct ReadRows {
            rows: u64,
        }
        self.writer
            .query(
                "SELECT toUInt64(ifNull(sum(read_rows), 0)) AS rows FROM system.query_log \
                 WHERE query_id = {id:String} AND type = 'QueryFinish'",
            )
            .with_setting("param_id", query_id)
            .fetch_optional::<ReadRows>()
            .await
            .ok()
            .flatten()
            .map(|row| row.rows)
            .unwrap_or(0)
    }
}

struct ProjectContext {
    ch_project_id: String,
    timezone: String,
}

enum AttemptEnd {
    Finished(Finished),
    /// The lease predicate failed. Nothing further is recorded as this attempt's
    /// result; the query is killed.
    Lost,
    /// Process shutdown. The lease is left for expiry recovery.
    Shutdown,
}

struct Finished {
    outcome: QueryOutcome,
    rows_read: u64,
    cancelled: bool,
}

impl Finished {
    fn label(&self) -> &'static str {
        if self.cancelled {
            return "cancelled";
        }
        match self.outcome {
            QueryOutcome::Succeeded(_) => "succeeded",
            QueryOutcome::Failed(_) => "failed",
        }
    }
}

fn heartbeat(lease_ttl: Duration) -> Duration {
    let half = lease_ttl / 2;
    if half.is_zero() {
        Duration::from_millis(500)
    } else {
        half
    }
}

fn problem(code: &'static str, title: &'static str, status: u16, detail: &str) -> QueryProblem {
    QueryProblem::new(code, title, status, detail)
}

fn resolve_problem(error: ResolveError) -> QueryProblem {
    match error {
        ResolveError::Insight(error) => {
            let body = turmeric_query::InsightProblem::from(&error);
            QueryProblem::new(body.code, body.title, body.status, body.detail)
        }
        ResolveError::ClickHouse(_) => {
            problem("query_failed", "Query failed", 500, "the query failed")
        }
    }
}

/// ClickHouse exception text, classified into a problem that quotes neither
/// the SQL nor the insight. Scan and time limits are the reader profile.
fn classify_clickhouse(text: &str) -> (QueryProblem, bool) {
    let scan = text.contains("TOO_MANY_ROWS")
        || text.contains("Code: 158")
        || text.contains("Code: 307")
        || text.contains("max_rows_to_read");
    let timed_out = text.contains("TIMEOUT_EXCEEDED") || text.contains("Code: 159");
    let cancelled = text.contains("QUERY_WAS_CANCELLED") || text.contains("Code: 394");
    if scan {
        (
            problem(
                "scan_limit",
                "Query scan limit exceeded",
                422,
                "the query read more rows than the project reader allows",
            ),
            false,
        )
    } else if timed_out {
        (
            problem(
                "execution_time",
                "Query time limit exceeded",
                422,
                "the query exceeded its execution time limit",
            ),
            false,
        )
    } else if cancelled {
        (
            problem("cancelled", "Query cancelled", 409, "the query was cancelled"),
            true,
        )
    } else {
        (
            problem("query_failed", "Query failed", 500, "the query failed"),
            false,
        )
    }
}

fn valid_query_id(query_id: &str) -> bool {
    let Some(hex) = query_id.strip_prefix("turmeric-") else {
        return false;
    };
    hex.len() == 32 && hex.bytes().all(|byte| byte.is_ascii_hexdigit())
}


/// Run one already-leased attempt to completion and return the stored job.
/// The production loop is [`Runner::run`]; tests use this to compare a direct
/// compilation with the persisted result.
pub async fn execute_lease(runner: &Runner, lease: QueryLease) -> Result<QueryJob, Error> {
    execute_lease_with(runner, lease, None).await
}

/// As [`execute_lease`], but the insight query uses `reader` when `Some`.
/// `None` is the production path. A test passes a reader with a tighter scan
/// cap than the shared profile; killing still uses the writer, and
/// compilation still goes through `compile_resolved`.
pub async fn execute_lease_with(
    runner: &Runner,
    lease: QueryLease,
    reader: Option<clickhouse::Client>,
) -> Result<QueryJob, Error> {
    let job_id = lease.job_id;
    let project_id = lease.project_id;
    runner
        .execute_attempt(lease, Arc::new(Notify::new()), reader)
        .await;
    runner.control.query_job(project_id, job_id).await
}

/// Kill `query_id` the way the loop kills an orphan.
pub async fn kill_query(runner: &Runner, query_id: &str) {
    runner.kill(query_id).await;
}

/// Whether `system.processes` still lists `query_id`.
pub async fn query_running(runner: &Runner, query_id: &str) -> bool {
    runner.query_running(query_id).await
}

/// Drain orphans once. Used by tests that expire a lease without driving the
/// whole loop, and by the loop before each claim.
pub async fn acknowledge_orphans(runner: &Runner) -> Result<(), Error> {
    runner.drain_orphans().await
}
