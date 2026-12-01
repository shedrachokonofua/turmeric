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
use turmeric_query::{
    CompileContext, EffectiveAccess, EffectiveScope, Insight, ResolveError, ResultBudget,
    compile_resolved, is_lease_expired, is_result_too_large,
};
use turmeric_telemetry::Metrics;
use uuid::Uuid;

/// One attempt's trusted compiler/execution capability plus the restricted
/// credential and effective access the runner re-checks before delivering.
type AttemptRead = (
    Box<dyn turmeric_query::ReadCapability + Send + Sync>,
    Option<(turmeric_chaccess::ReadCapability, Option<EffectiveAccess>)>,
);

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
    /// In-process results. `None` in a test that does not exercise the cache;
    /// production sets it to the process cache.
    cache: Option<crate::query_cache::Cache>,
    /// Name stored as `lease_owner`. Not a secret and not a metric label.
    owner: String,
    lease_ttl: Duration,
}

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
            cache: None,
            owner: owner.into(),
            lease_ttl,
        }
    }

    /// Results this process serves without ClickHouse, shared with the HTTP
    /// routes. A hit there never reaches this runner.
    pub fn with_cache(mut self, cache: crate::query_cache::Cache) -> Self {
        self.cache = Some(cache);
        self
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
        stop: watch::Receiver<bool>,
        running: Arc<tokio::sync::Mutex<Vec<Inflight>>>,
    ) {
        self.serve_with(stop, running, || tokio::time::sleep(POLL_INTERVAL))
            .await;
    }

    /// The claim loop. `fallback` creates the future that bounds one idle
    /// wait when no notification arrives: the production loop passes
    /// `POLL_INTERVAL`, and a test supplies its own future to observe
    /// exactly what woke the wait.
    async fn serve_with<F, Fut>(
        self: Arc<Self>,
        mut stop: watch::Receiver<bool>,
        running: Arc<tokio::sync::Mutex<Vec<Inflight>>>,
        mut fallback: F,
    ) where
        F: FnMut() -> Fut,
        Fut: Future<Output = ()>,
    {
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
                Ok(None) => self.idle(&mut stop, &mut listener, &mut fallback).await,
                Err(error) => {
                    tracing::warn!(error = %error, "query runner: claim failed");
                    self.idle(&mut stop, &mut listener, &mut fallback).await;
                }
            }
        }
    }

    /// Waits for the next query-job notification, or for the fallback
    /// (`POLL_INTERVAL` in production). Enqueue, completion, cancellation,
    /// orphan acknowledgement, recovery and cap changes all notify, so a
    /// freed slot or a new job is claimed at once instead of after the poll.
    /// A listener that is down is reconnected here; while it cannot connect,
    /// the fallback alone bounds the wait, which is why the loop never stalls
    /// on a lost connection.
    async fn idle<F, Fut>(
        &self,
        stop: &mut watch::Receiver<bool>,
        listener: &mut Option<PgListener>,
        fallback: &mut F,
    ) where
        F: FnMut() -> Fut,
        Fut: Future<Output = ()>,
    {
        if listener.is_none() {
            *listener = self.control.query_job_listener().await.ok();
        }
        if wait_for_wake(stop, listener, fallback).await == Wake::ListenerFailed {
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
                let cached = finished.cached.clone();
                match self
                    .control
                    .complete_query_job(lease, finished.outcome)
                    .await
                {
                    Ok(job) => {
                        if job.state == turmeric_control::QueryJobState::Succeeded
                            && let Some(cached) = cached
                        {
                            self.admit(job.project_id, cached).await;
                        }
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
        let Some(details) = self.control.read_project(lease.project_id).await.ok() else {
            return self.fail(problem(
                "project_missing",
                "Project missing",
                404,
                "the project no longer exists",
            ));
        };
        let project = details.project;
        let (read, capability): AttemptRead = match reader_override {
            Some(client) => (
                Box::new(turmeric_query::ProjectReadCapability::new(
                    client,
                    project.ch_project_id.clone(),
                )),
                None,
            ),
            None => match self.attempt_reader(lease, &project).await {
                Ok((capability, access)) => {
                    let read: Box<dyn turmeric_query::ReadCapability + Send + Sync> =
                        Box::new(capability.clone());
                    (read, Some((capability, access)))
                }
                Err(problem) => return self.fail(problem),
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
            timezone: &details.settings.timezone,
            now,
            test_account_filters: &details.settings.test_account_filters,
        };
        let compiled = match compile_resolved(read.as_ref(), &insight, context).await {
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
        if let Some((capability, access)) = &capability {
            let current = match access {
                Some(access) => capability.check(access),
                None => capability.check_current(),
            };
            if current.is_err() {
                return self.fail(problem(
                    "reader_unavailable",
                    "Reader unavailable",
                    503,
                    "the read credential changed or was revoked",
                ));
            }
        }
        let marks_before = self.control.data_marks(lease.project_id).await.ok();
        let authority = self.authority_for(&lease.principal, lease.project_id).await;
        let cache_key = match (authority, marks_before) {
            (Some(authority), Some(marks)) => {
                self.cache_key(
                    lease.project_id,
                    &insight,
                    &details.settings.timezone,
                    &authority,
                    marks,
                    now,
                )
                .await
            }
            _ => None,
        };
        let executed = compiled.execute_measured(
            read.as_ref(),
            Some(query_id.as_str()),
            None,
            Some(lease.expires_at),
            Some(ResultBudget::job()),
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
        self.finish_measured(executed, cache_key, marks_before, &capability)
    }
    fn finish_measured(
        &self,
        executed: Result<turmeric_query::Measured, clickhouse::error::Error>,
        cache_key: Option<turmeric_query::CacheKey>,
        marks: Option<turmeric_control::DataMarks>,
        capability: &Option<(
            turmeric_chaccess::ReadCapability,
            Option<turmeric_query::EffectiveAccess>,
        )>,
    ) -> AttemptEnd {
        match executed {
            Ok(measured) => {
                if let Some((capability, access)) = &capability {
                    let current = match access {
                        Some(access) => capability.check(access),
                        None => capability.check_current(),
                    };
                    if current.is_err() {
                        return self.fail(problem(
                            "reader_unavailable",
                            "Reader unavailable",
                            503,
                            "the read credential changed before the result was delivered",
                        ));
                    }
                }
                let outcome = match serde_json::to_value(&measured.result) {
                    Ok(value) => QueryOutcome::Succeeded(value),
                    Err(_) => QueryOutcome::Failed(problem(
                        "result_not_storable",
                        "Query result not storable",
                        422,
                        "the result could not be encoded as JSON",
                    )),
                };
                let cached = match &outcome {
                    QueryOutcome::Succeeded(value) => match (cache_key, marks) {
                        (Some(key), Some(marks)) => Some(CachedResult {
                            key,
                            value: value.clone(),
                            marks,
                        }),
                        _ => None,
                    },
                    QueryOutcome::Failed(_) => None,
                };
                AttemptEnd::Finished(Finished {
                    outcome,
                    rows_read: measured.read_rows.unwrap_or(0),
                    cancelled: false,
                    cached,
                })
            }
            Err(error) => {
                if is_lease_expired(&error) {
                    return AttemptEnd::Lost;
                }
                // Decoding refused the result before it was built. This is not
                // a ClickHouse error: the code is the local budget refusal.
                if is_result_too_large(&error) {
                    return self.fail(problem(
                        "result_too_large",
                        "Query result too large",
                        422,
                        "the result exceeds 1048576 bytes of JSON",
                    ));
                }
                // An error response carries no summary the client can read,
                // so a failed or cancelled attempt reports no rows read.
                let text = error.to_string();
                let (problem, cancelled) = classify_clickhouse(&text);
                AttemptEnd::Finished(Finished {
                    outcome: QueryOutcome::Failed(problem),
                    rows_read: 0,
                    cancelled,
                    cached: None,
                })
            }
        }
    }

    /// Stores a result the job accepted, and only when the project's data
    /// mark is still the one captured before the scan. A write during the
    /// scan is not in the result, so the result is not labelled with it.
    async fn admit(&self, project: Uuid, cached: CachedResult) {
        let Some(cache) = &self.cache else {
            return;
        };
        let Ok(marks) = self.control.data_marks(project).await else {
            return;
        };
        if marks != cached.marks {
            return;
        }
        cache.insert(&cached.key, project, marks, &cached.value);
    }

    fn fail(&self, problem: QueryProblem) -> AttemptEnd {
        AttemptEnd::Finished(Finished {
            outcome: QueryOutcome::Failed(problem),
            rows_read: 0,
            cancelled: false,
            cached: None,
        })
    }

    /// Builds the reader capability for a leased job from its recorded
    /// principal and the current effective access context. A restricted
    /// context needs a ready descriptor; a missing, stale or unready surface
    /// fails the job instead of falling back to the project reader.
    async fn attempt_reader(
        &self,
        lease: &QueryLease,
        project: &turmeric_control::Project,
    ) -> std::result::Result<
        (turmeric_chaccess::ReadCapability, Option<EffectiveAccess>),
        QueryProblem,
    > {
        let access = match self
            .control
            .resolve_recorded_access(project.id, &lease.principal)
            .await
        {
            Ok(access) => access,
            Err(error) => {
                tracing::error!(error = %error, job_id = %lease.job_id, "query runner: access resolution failed");
                return Err(problem(
                    "reader_unavailable",
                    "Reader unavailable",
                    503,
                    "the query's effective access could not be resolved",
                ));
            }
        };
        let Some(access) = access else {
            return self
                .readers
                .project_capability(&project.ch_project_id)
                .map(|capability| (capability, None))
                .map_err(|error| {
                    tracing::error!(error = %error, "query runner: project-reader credential rejected");
                    problem(
                        "reader_unavailable",
                        "Project reader unavailable",
                        500,
                        "no read-only credential is mounted for the project",
                    )
                });
        };
        let descriptor = match &access.scope {
            EffectiveScope::Unrestricted => None,
            EffectiveScope::Restricted(_) => {
                match self
                    .readers
                    .published_descriptor(&project.ch_project_id, &access)
                {
                    Some(descriptor) => Some(descriptor),
                    None => {
                        tracing::warn!(
                            job_id = %lease.job_id,
                            project_id = %project.id,
                            "query runner: restricted read surface is not published"
                        );
                        return Err(problem(
                            "reader_unavailable",
                            "Restricted reader unavailable",
                            503,
                            "the restricted read surface is not published",
                        ));
                    }
                }
            }
        };
        self.readers
            .capability(project, &access, descriptor.as_ref())
            .map(|capability| (capability, Some(access)))
            .map_err(|error| {
                tracing::error!(error = %error, job_id = %lease.job_id, "query runner: reader capability rejected");
                problem(
                    "reader_unavailable",
                    "Reader unavailable",
                    503,
                    "the read capability does not match the current access context",
                )
            })
    }
    /// The canonical key, when the cache is on and the insight's definition
    /// versions can be read. A failure leaves the execution uncached: the
    /// result is still stored on the job, just not reused. `authority` is the
    /// one resolved for the actor who queued the job.
    async fn cache_key(
        &self,
        project_id: Uuid,
        insight: &Insight,
        timezone: &str,
        authority: &turmeric_query::Authority,
        marks: turmeric_control::DataMarks,
        now: DateTime<Utc>,
    ) -> Option<turmeric_query::CacheKey> {
        self.cache.as_ref()?;
        let references = turmeric_query::References::of_insight(insight, &[]).ok()?;
        let virtual_events = references
            .virtual_events
            .iter()
            .cloned()
            .collect::<Vec<_>>();
        let derived = references.derived.iter().cloned().collect::<Vec<_>>();
        let definitions = turmeric_query::DefinitionVersions {
            virtual_events: self
                .control
                .definition_versions(
                    project_id,
                    turmeric_control::DefinitionKind::VirtualEvents,
                    &virtual_events,
                )
                .await
                .ok()?,
            property_rules: self
                .control
                .definition_versions(
                    project_id,
                    turmeric_control::DefinitionKind::PropertyRules,
                    &derived,
                )
                .await
                .ok()?,
            lookup_tables: self
                .control
                .definition_versions(
                    project_id,
                    turmeric_control::DefinitionKind::LookupTables,
                    &derived,
                )
                .await
                .ok()?,
        };
        Some(crate::query_cache::key_for(
            insight,
            project_id,
            timezone,
            &definitions,
            authority,
            marks,
            now,
        ))
    }

    /// The authority the job's actor has now. `None` when the label does not
    /// name a member or service account, or when the control plane cannot
    /// resolve it: the result is then not cached, so a failed read cannot
    /// label a result with an authority it did not see.
    async fn authority_for(
        &self,
        label: &str,
        project_id: Uuid,
    ) -> Option<turmeric_query::Authority> {
        let principal = self
            .control
            .principal_for_label(label, project_id)
            .await
            .ok()?;
        self.control
            .resolve_effective_access(&principal, project_id)
            .await
            .ok()
            .map(|access| access.authority)
    }

    async fn created_at(&self, project_id: Uuid, job_id: Uuid) -> DateTime<Utc> {
        self.control
            .query_job(project_id, job_id)
            .await
            .map(|job| job.created_at)
            .unwrap_or_else(|_| Utc::now())
    }
}

/// What ended one idle wait. Production only needs to know whether the
/// listener must be dropped; the other outcomes let a test hold the fallback
/// future and assert which branch woke the wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wake {
    /// Shutdown was requested.
    Stopped,
    /// The listener delivered a notification.
    Notified,
    /// The fallback future elapsed.
    Polled,
    /// The listener connection failed; the next wait reconnects.
    ListenerFailed,
}

/// Wait for a notification, shutdown, or the fallback created by `fallback`.
/// The fallback factory runs after the listener is in hand, so a notification
/// committed after it returns is observed by this wait rather than the next
/// poll. A listener failure is kept to `POLL_INTERVAL` here: the connection is
/// gone, so returning at once would busy-loop the claim.
async fn wait_for_wake<F, Fut>(
    stop: &mut watch::Receiver<bool>,
    listener: &mut Option<PgListener>,
    fallback: &mut F,
) -> Wake
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ()>,
{
    if let Some(listener) = listener.as_mut() {
        tokio::select! {
            result = stop.changed() => {
                let _ = result;
                Wake::Stopped
            }
            result = listener.recv() => match result {
                Ok(_) => Wake::Notified,
                Err(error) => {
                    tracing::warn!(
                        error = %error,
                        "query runner: listener failed; polling until it reconnects"
                    );
                    // The connection is gone, so no notification can arrive.
                    // Keep this wait to the poll interval rather than
                    // returning at once and busy-looping the claim.
                    tokio::time::sleep(POLL_INTERVAL).await;
                    Wake::ListenerFailed
                }
            },
            () = fallback() => Wake::Polled,
        }
    } else {
        tokio::select! {
            result = stop.changed() => {
                let _ = result;
                Wake::Stopped
            }
            () = fallback() => Wake::Polled,
        }
    }
}

/// Records `outcome` on the `query.job` span this attempt is instrumented
/// with. Recording the current span keeps the field on the span that closes
/// with the future, rather than on a guard held across an await.
fn record_outcome(outcome: &str) {
    tracing::Span::current().record("outcome", outcome);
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
    /// Present only for a success the job may store. Admitted after it does.
    cached: Option<CachedResult>,
}

#[derive(Clone)]
struct CachedResult {
    key: turmeric_query::CacheKey,
    value: serde_json::Value,
    marks: turmeric_control::DataMarks,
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

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use serde_json::json;
    use sqlx::Connection as _;
    use tokio::sync::{Mutex, mpsc, oneshot};
    use turmeric_chaccess::{ReaderFactory, ReaderManifest};
    use turmeric_control::{Actor, NewProject, NewQueryJob, ProjectSettings, QueryJobState};
    use turmeric_telemetry::Metrics;
    use uuid::Uuid;

    use super::*;

    const TTL: Duration = Duration::from_secs(30);
    /// A hang watchdog, not a latency bound: the test's claim is proved by
    /// the held fallback, so a loaded runner must not turn it red.
    const WATCHDOG: Duration = Duration::from_secs(30);

    struct World {
        control: Control,
        project_id: Uuid,
    }

    async fn world() -> Option<World> {
        let database = match std::env::var("TURMERIC_DATABASE_URL") {
            Ok(url) => url,
            Err(_) if required() => panic!("TURMERIC_DATABASE_URL must be set"),
            Err(_) => return None,
        };
        let name = format!("trun_{}", Uuid::new_v4().simple());
        let mut admin = sqlx::PgConnection::connect(&database)
            .await
            .expect("postgres");
        sqlx::query(&format!("CREATE DATABASE {name}"))
            .execute(&mut admin)
            .await
            .expect("create database");
        let mut url = url::Url::parse(&database).expect("database url");
        url.set_path(&name);
        let control = Control::connect(url.as_str()).await.expect("control");
        control.migrate().await.expect("migrate");
        let suffix = Uuid::new_v4().simple().to_string();
        let org = control
            .create_org(&format!("org-{suffix}"), "Runner", &Actor::Platform)
            .await
            .expect("org");
        let created = control
            .create_project(
                NewProject {
                    org_id: org.id,
                    slug: format!("p-{suffix}"),
                    name: "Runner".into(),
                    ch_project_id: format!("qr{suffix}")[..16].to_string(),
                    origins: vec!["https://a.test".into()],
                    settings: ProjectSettings::default(),
                },
                &Actor::Platform,
            )
            .await
            .expect("project");
        Some(World {
            control,
            project_id: created.project.id,
        })
    }

    fn required() -> bool {
        std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1")
    }

    impl World {
        /// The production wait and claim loop, with the writer and readers
        /// never reached: an empty reader manifest fails the attempt closed
        /// after the claim, before ClickHouse is contacted.
        fn runner(&self) -> Runner {
            Runner::new(
                self.control.clone(),
                turmeric_store::client("http://127.0.0.1:9", "default", ""),
                ReaderFactory::new(
                    "http://127.0.0.1:9",
                    ReaderManifest::parse(b"{\"version\":2,\"projects\":{},\"restricted\":{}}")
                        .expect("empty manifest"),
                ),
                Metrics::in_memory(),
                "api-test",
                TTL,
            )
        }

        async fn enqueue(&self) -> QueryJob {
            self.control
                .enqueue_query_job(NewQueryJob {
                    project_id: self.project_id,
                    principal: "member:runner".into(),
                    insight: json!({"kind": "trends"}),
                })
                .await
                .expect("enqueue")
        }

        async fn wait_for_state(&self, job_id: Uuid, state: QueryJobState) -> QueryJobState {
            let deadline = Instant::now() + WATCHDOG;
            loop {
                let job = self
                    .control
                    .query_job(self.project_id, job_id)
                    .await
                    .expect("job");
                if job.state == state {
                    return job.state;
                }
                assert!(
                    Instant::now() < deadline,
                    "job never reached {}; it is {}",
                    state.as_str(),
                    job.state.as_str()
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
    }

    #[tokio::test]
    async fn run_wakes_on_a_notification_instead_of_waiting_out_the_poll() {
        let Some(world) = world().await else { return };
        let runner = Arc::new(world.runner());
        let (ready_tx, mut ready_rx) = mpsc::unbounded_channel();
        let (stop_tx, stop_rx) = watch::channel(false);
        let running = Arc::new(Mutex::new(Vec::new()));
        let handle = tokio::spawn({
            let running = Arc::clone(&running);
            async move {
                runner
                    .serve_with(stop_rx, running, move || {
                        // The future is polled only once LISTEN is established
                        // and the idle select is waiting. Signal readiness
                        // then, and hold the fallback pending: only a
                        // notification can end this wait.
                        let ready = ready_tx.clone();
                        async move {
                            let _ = ready.send(());
                            std::future::pending().await
                        }
                    })
                    .await;
            }
        });
        tokio::time::timeout(WATCHDOG, ready_rx.recv())
            .await
            .expect("the claim loop must reach an idle wait")
            .expect("the readiness channel stays open");
        let job = world.enqueue().await;
        // The fallback is still pending, so the claim that follows can only
        // come from the listener's notification. The attempt then fails closed
        // before ClickHouse because the manifest has no reader.
        world.wait_for_state(job.id, QueryJobState::Failed).await;
        // Let the attempt task leave the in-flight table, so stopping the loop
        // has nothing to kill.
        tokio::time::timeout(WATCHDOG, async {
            loop {
                if running.lock().await.is_empty() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the attempt task finishes");
        let _ = stop_tx.send(true);
        tokio::time::timeout(WATCHDOG, handle)
            .await
            .expect("the claim loop stops")
            .expect("claim loop");
    }

    #[tokio::test]
    async fn idle_wait_falls_back_to_the_poll_future_without_a_notification() {
        let (_stop_tx, mut stop_rx) = watch::channel(false);
        let mut listener = None;
        let (release_tx, release_rx) = oneshot::channel();
        let mut release_rx = Some(release_rx);
        let mut fallback = move || {
            let release = release_rx.take();
            async move {
                match release {
                    Some(release) => {
                        let _ = release.await;
                    }
                    None => std::future::pending().await,
                }
            }
        };
        let waiting = wait_for_wake(&mut stop_rx, &mut listener, &mut fallback);
        tokio::pin!(waiting);
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut waiting)
                .await
                .is_err(),
            "without a listener and before its release, only the fallback can wake the wait"
        );
        release_tx.send(()).expect("release the fallback");
        let wake = tokio::time::timeout(WATCHDOG, waiting)
            .await
            .expect("releasing the fallback must wake the wait");
        assert_eq!(wake, Wake::Polled);
    }
}
