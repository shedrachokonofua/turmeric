//! The query-job executor (spec §8.3, §11).
//!
//! It runs inside the API role. That process already holds the mounted
//! project-reader factory and the writer client; a separate worker would be a
//! second credential consumer, and the ingest worker has no readers. The
//! reader profile is `readonly = 1`, so `KILL QUERY` is issued by the writer,
//! the same way schema migration kills a statement it no longer owns.
//!
//! Every attempt goes through `compile_resolved` and then
//! `Compiled::execute_measured`. The runner does not match on insight kind.
//! Definition versions stay inside that path (`FINAL` selects the latest); the
//! stored result is the `QueryResult` alone. The rows read come from the
//! response summary and are reported as telemetry, never stored.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Deserialize;
use tokio::sync::{Notify, watch};
use tracing::Instrument as _;
use turmeric_chaccess::ReaderFactory;
use turmeric_control::{
    Control, Error, PgListener, QueryJob, QueryLease, QueryOutcome, QueryProblem,
};
use turmeric_query::{CompileContext, Insight, ResolveError, compile_resolved, is_lease_expired};
use turmeric_telemetry::Metrics;
use uuid::Uuid;

/// Lease length for an attempt. Renewal happens at half of this, so one
/// missed heartbeat still leaves the lease valid.
pub const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(30);
/// How long `idle` waits for a notification before polling anyway. A
/// notification (enqueue, completion, cancellation, orphan acknowledgement,
/// recovery, cap change) wakes the loop at once; this timeout is the recovery
/// bound, because notifications are not delivered while the listener's
/// connection is down.
pub const POLL_INTERVAL: Duration = Duration::from_secs(2);
/// How long a kill is retried. A query can still be in flight when the first
/// `KILL QUERY` runs.
const KILL_ATTEMPTS: u32 = 20;
const KILL_INTERVAL: Duration = Duration::from_millis(100);

/// What one API process needs to execute jobs.
pub struct Runner {
    control: Control,
    /// Writer/admin client. Used only to kill a query by id and to read
    /// `system.processes`. Never used to read project data.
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
            // An unconfirmed kill leaves the query listed. Recovery's orphan
            // drain, in whichever process next claims, retries it.
            runner.kill(&row.query_id).await;
        }
    }

    async fn serve(
        self: Arc<Self>,
        mut stop: watch::Receiver<bool>,
        running: Arc<tokio::sync::Mutex<Vec<Inflight>>>,
    ) {
        // A claim that finds nothing waits on the channel, not on the poll
        // interval. The listener is reconnected inside `idle` whenever it is
        // down, so a lost connection degrades to polling, never to a stall.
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
            match self
                .control
                .claim_query_job(&self.owner, self.lease_ttl)
                .await
            {
                Ok(Some(lease)) => {
                    let shutdown = Arc::new(Notify::new());
                    running.lock().await.push(Inflight {
                        query_id: lease.query_id.clone(),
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
                Ok(None) => self.idle(&mut stop, &mut listener).await,
                Err(error) => {
                    tracing::warn!(error = %error, "query runner: claim failed");
                    self.idle(&mut stop, &mut listener).await;
                }
            }
        }
    }

    /// Waits for the next query-job notification, or for `POLL_INTERVAL`.
    /// Enqueue, completion, cancellation, orphan acknowledgement, recovery
    /// and cap changes all notify, so a freed slot or a new job is claimed at
    /// once instead of after the poll. A listener that is down is reconnected
    /// here; while it cannot connect, the timeout alone bounds the wait, which
    /// is why the loop never stalls on a lost connection.
    async fn idle(&self, stop: &mut watch::Receiver<bool>, listener: &mut Option<PgListener>) {
        if listener.is_none() {
            *listener = self.control.query_job_listener().await.ok();
        }
        let mut listener_failed = false;
        if let Some(listener) = listener.as_mut() {
            tokio::select! {
                result = stop.changed() => {
                    let _ = result;
                }
                result = listener.recv() => match result {
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(
                            error = %error,
                            "query runner: listener failed; polling until it reconnects"
                        );
                        // The connection is gone, so no notification can
                        // arrive. Keep this wait to the poll interval rather
                        // than returning at once and busy-looping the claim.
                        tokio::time::sleep(POLL_INTERVAL).await;
                        listener_failed = true;
                    }
                },
                () = tokio::time::sleep(POLL_INTERVAL) => {}
            }
        } else {
            tokio::select! {
                result = stop.changed() => {
                    let _ = result;
                }
                () = tokio::time::sleep(POLL_INTERVAL) => {}
            }
        }
        if listener_failed {
            // Drop it so the next wait reconnects, rather than recv-ing on a
            // dead connection forever.
            *listener = None;
        }
    }

    /// Kills every orphan that has passed its fence, then acknowledges it. An
    /// orphan is acknowledged only once its kill is confirmed, because that frees
    /// its job for a new attempt. A job with an orphan is not leasable, so an
    /// orphan that survives its kill keeps its job fenced. It also stops this
    /// drain: the next drain retries the same oldest orphan first.
    async fn drain_orphans(&self) -> Result<(), Error> {
        while let Some(orphan) = self.control.next_orphan_query().await? {
            if !self.kill(&orphan.query_id).await {
                tracing::warn!(
                    "query runner: orphan query still listed after kill; its job stays fenced"
                );
                return Ok(());
            }
            if self.control.acknowledge_orphan_query(&orphan).await? {
                self.metrics.record_query_cancelled();
            }
        }
        Ok(())
    }

    /// `KILL QUERY` for `query_id` on the writer. See [`kill_on`].
    pub async fn kill(&self, query_id: &str) -> bool {
        kill_on(&self.writer, query_id).await
    }

    async fn execute_attempt(
        &self,
        lease: QueryLease,
        shutdown: Arc<Notify>,
        reader: Option<clickhouse::Client>,
    ) {
        // Instrument the future. `span.enter()` held across these awaits would
        // stay entered on whichever worker the task suspended on, so other
        // tasks' events would be recorded inside it, and a resume on another
        // worker would never close it.
        let span = tracing::info_span!("query.job", outcome = tracing::field::Empty);
        self.execute_entered(lease, shutdown, reader)
            .instrument(span)
            .await;
    }

    async fn execute_entered(
        &self,
        mut lease: QueryLease,
        shutdown: Arc<Notify>,
        reader: Option<clickhouse::Client>,
    ) {
        let created = self.created_at(lease.project_id, lease.job_id).await;
        let started = Utc::now();
        let query_id = lease.query_id.clone();
        let end = self.run_attempt(&mut lease, &shutdown, reader).await;
        let ran = (Utc::now() - started).to_std().unwrap_or(Duration::ZERO);
        let queued = (started - created).to_std().unwrap_or(Duration::ZERO);
        match end {
            AttemptEnd::Shutdown => {
                // The lease stays running and ends unfinished. Recovery turns the
                // query id into an orphan, which the drain counts once acknowledged.
                self.kill(&query_id).await;
                record_outcome("lease_lost");
                self.metrics.record_query_job("lease_lost", queued, ran, 0);
            }
            AttemptEnd::Lost => {
                self.kill(&query_id).await;
                record_outcome("lease_lost");
                self.metrics.record_query_job("lease_lost", queued, ran, 0);
            }
            AttemptEnd::Finished(finished) => {
                let rows = finished.rows_read;
                let label = finished.label();
                match self
                    .control
                    .complete_query_job(lease, finished.outcome)
                    .await
                {
                    Ok(_) => {
                        record_outcome(label);
                        self.metrics.record_query_job(label, queued, ran, rows);
                        if label == "cancelled" {
                            self.metrics.record_query_cancelled();
                        }
                    }
                    Err(Error::LeaseLost) => {
                        record_outcome("lease_lost");
                        self.metrics
                            .record_query_job("lease_lost", queued, ran, rows);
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
        // The attempt future borrows the lease, so the heartbeat that renews
        // it lives inside the attempt, next to the query.
        let work = self.attempt(lease, reader);
        tokio::pin!(work);
        tokio::select! {
            biased;
            () = shutdown.notified() => AttemptEnd::Shutdown,
            result = &mut work => result,
        }
    }
    /// Compile, then execute. A lease already gone before the query is sent
    /// returns [`AttemptEnd::Lost`] and never contacts ClickHouse, so a
    /// cancellation that won the race cannot leave a live query behind. A start
    /// that the guard refuses after the lease deadline ends the same way.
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
        // No per-query `max_execution_time`: the reader profile is
        // `readonly = 1`, which refuses a value that differs from it, so the
        // profile's cap (`turmeric_chaccess::MAX_EXECUTION_TIME_SECS`) is the
        // only time limit, and it ends a query that started before its lease
        // was lost. The lease deadline is the start guard: ClickHouse refuses a
        // start after `lease.expires_at`, so a lost lease cannot start a query
        // late. The deadline is copied, so the heartbeat can still renew.
        let executed = compiled.execute_measured(
            &reader,
            Some(query_id.as_str()),
            None,
            Some(lease.expires_at),
        );
        tokio::pin!(executed);
        let mut renew_at = tokio::time::interval(heartbeat(self.lease_ttl));
        renew_at.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        renew_at.tick().await;
        let executed = loop {
            tokio::select! {
                result = &mut executed => break result,
                _ = renew_at.tick() => {
                    if self.control.renew_query_lease(lease, self.lease_ttl).await.is_err() {
                        return AttemptEnd::Lost;
                    }
                }
            }
        };
        match executed {
            Ok(measured) => {
                let outcome = match serde_json::to_value(&measured.result) {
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
                    rows_read: measured.read_rows.unwrap_or(0),
                    cancelled: false,
                })
            }
            Err(error) => {
                // The guard refused a start after the lease deadline. The lease
                // is gone, so the attempt ends as lost and records nothing more.
                if is_lease_expired(&error) {
                    return AttemptEnd::Lost;
                }
                // An error response carries no summary the client can read,
                // so a failed or cancelled attempt reports no rows read.
                let text = error.to_string();
                let (problem, cancelled) = classify_clickhouse(&text);
                AttemptEnd::Finished(Finished {
                    outcome: QueryOutcome::Failed(problem),
                    rows_read: 0,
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
}

/// Records `outcome` on the `query.job` span this attempt is instrumented
/// with. Recording the current span keeps the field on the span that closes
/// with the future, rather than on a guard held across an await.
fn record_outcome(outcome: &str) {
    tracing::Span::current().record("outcome", outcome);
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
            problem(
                "cancelled",
                "Query cancelled",
                409,
                "the query was cancelled",
            ),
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

/// `KILL QUERY WHERE query_id = '<id>' SYNC` on `writer`, retried until a read
/// of `system.processes` no longer lists the id. Returns `true` only on that
/// read. A denied kill (the writer lacks `KILL QUERY`), an unreadable list, or a
/// query still listed after every retry returns `false`. The id is `turmeric-`
/// plus 32 hex digits, the form a lease grant writes, so it is safe to
/// interpolate; any other id is refused and returns `false`.
///
/// A `true` result means the query is not running now. It does not mean the
/// query can never start: a holder may still send it before its lease deadline,
/// so only the orphan drain acknowledges a job, after the fence. A cancelling
/// request may call this at once; a kill before the fence only stops an early
/// start sooner.
pub async fn kill_on(writer: &clickhouse::Client, query_id: &str) -> bool {
    if !valid_query_id(query_id) {
        tracing::warn!("query runner: refused to kill a query id that is not a lease id");
        return false;
    }
    let statement = format!("KILL QUERY WHERE query_id = '{query_id}' SYNC");
    let mut reason = String::new();
    for _ in 0..KILL_ATTEMPTS {
        reason =
            match tokio::time::timeout(Duration::from_secs(1), writer.query(&statement).execute())
                .await
            {
                Ok(Ok(())) => "system.processes still lists the query".to_owned(),
                Ok(Err(error)) => format!("KILL QUERY failed: {error}"),
                Err(_) => "KILL QUERY timed out".to_owned(),
            };
        match listed_on(writer, query_id).await {
            Some(false) => return true,
            Some(true) => {}
            None => reason = "system.processes could not be read".to_owned(),
        }
        tokio::time::sleep(KILL_INTERVAL).await;
    }
    tracing::warn!(reason = %reason, "query runner: query not confirmed killed");
    false
}

/// Whether `system.processes` lists `query_id`. `None` when the list cannot be
/// read, which is never taken as proof that the query is gone.
async fn listed_on(writer: &clickhouse::Client, query_id: &str) -> Option<bool> {
    #[derive(Deserialize, clickhouse::Row)]
    struct Present {
        present: u8,
    }
    writer
        .query(
            "SELECT toUInt8(count() > 0) AS present FROM system.processes WHERE query_id = {id:String}",
        )
        .with_setting("param_id", query_id)
        .fetch_optional::<Present>()
        .await
        .ok()
        .flatten()
        .map(|row| row.present == 1)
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

/// Kill `query_id` the way the loop kills an orphan. `true` only when the
/// kill is confirmed; see [`Runner::kill`].
pub async fn kill_query(runner: &Runner, query_id: &str) -> bool {
    runner.kill(query_id).await
}

/// Whether `system.processes` lists `query_id`. An unreadable list counts as
/// listed, so the caller never treats an unknown state as finished.
pub async fn query_running(runner: &Runner, query_id: &str) -> bool {
    listed_on(&runner.writer, query_id).await.unwrap_or(true)
}

/// Drain orphans once. Used by tests that expire a lease without driving the
/// whole loop, and by the loop before each claim. An orphan whose kill is not
/// confirmed stays unacknowledged, so this returns `Ok` with its job fenced.
pub async fn acknowledge_orphans(runner: &Runner) -> Result<(), Error> {
    runner.drain_orphans().await
}
