//! Durable query jobs against Postgres. Each test gets a database of its own,
//! so the global cap and the claim order are not shared with other tests.
//! Skips unless `TURMERIC_DATABASE_URL` is set; `TURMERIC_REQUIRE_SERVICES=1`
//! turns a missing database into a failure.

use std::time::Duration;

use serde_json::{Value, json};
use sqlx::Connection as _;
use sqlx::postgres::{PgListener, PgNotification};
use turmeric_control::{
    Actor, Control, Error, MAX_QUERY_ATTEMPTS, MAX_RESULT_BYTES, NewProject, NewQueryJob,
    OrphanQuery, ProjectSettings, QueryJob, QueryJobState, QueryLease, QueryOutcome, QueryProblem,
};
use uuid::Uuid;

const TTL: Duration = Duration::from_secs(30);
/// The lease TTL for tests that let a lease expire.
const SHORT_TTL: Duration = Duration::from_secs(1);
/// Sleeps past `SHORT_TTL`, as a crashed runner would leave its lease. The
/// minimum lease TTL is one second, so this is just over it.
const PAST_EXPIRY: Duration = Duration::from_millis(1100);
/// The orphan fence the test `Control` handles are configured with; production
/// uses `turmeric_control::ORPHAN_FENCE`. Every wait for a fence sleeps past
/// this value, so the fenced and unfenced orderings are tested as before. Two
/// seconds leaves the "not yet listed" assertions, which run right after the
/// expiry is recovered, a margin against a stalled CI runner.
const TEST_ORPHAN_FENCE: Duration = Duration::from_secs(2);

/// A fresh database on the configured server, or `None` when services are
/// not configured.
async fn fresh_database_url() -> Option<String> {
    let base = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_DATABASE_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping query job tests: TURMERIC_DATABASE_URL is not set");
            return None;
        }
    };
    let name = format!("tqj_{}", Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(&base)
        .await
        .expect("connect to Postgres");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .expect("create the test database");
    let mut url = url::Url::parse(&base).expect("TURMERIC_DATABASE_URL is a URL");
    url.set_path(&name);
    Some(url.to_string())
}

async fn fresh() -> Option<(String, Control)> {
    let url = fresh_database_url().await?;
    let control = Control::connect(&url)
        .await
        .expect("connect to the test database")
        .with_orphan_fence(TEST_ORPHAN_FENCE);
    control.migrate().await.expect("migrate the control schema");
    Some((url, control))
}

async fn new_project(
    control: &Control,
    settings: ProjectSettings,
) -> turmeric_control::Result<Uuid> {
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("org-{suffix}"), "Test org", &Actor::Platform)
        .await
        .expect("create org");
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: format!("project-{suffix}"),
                name: "Test project".into(),
                ch_project_id: format!("ch-{suffix}"),
                origins: vec!["https://a.test".into()],
                settings,
            },
            &Actor::Platform,
        )
        .await?;
    Ok(created.project.id)
}

async fn project(control: &Control, max_concurrent_queries: u32) -> Uuid {
    new_project(
        control,
        ProjectSettings {
            max_concurrent_queries,
            ..ProjectSettings::default()
        },
    )
    .await
    .expect("create project")
}

fn insight() -> Value {
    json!({"kind": "trends", "name": "q"})
}

async fn enqueue(control: &Control, project: Uuid) -> QueryJob {
    control
        .enqueue_query_job(NewQueryJob {
            project_id: project,
            principal: "member:test".into(),
            insight: insight(),
        })
        .await
        .expect("enqueue")
}

async fn try_lease(control: &Control, owner: &str, ttl: Duration) -> Option<QueryLease> {
    control
        .claim_query_job(owner, ttl)
        .await
        .expect("claim a query job")
}

async fn lease(control: &Control, owner: &str, ttl: Duration) -> QueryLease {
    try_lease(control, owner, ttl)
        .await
        .expect("a queued job is leased")
}

/// `count` runners, each with its own connection pool, claim at once.
async fn concurrent_claims(url: &str, count: usize) -> Vec<QueryLease> {
    let mut tasks = Vec::with_capacity(count);
    for index in 0..count {
        let runner = Control::connect(url).await.expect("connect a runner");
        tasks.push(tokio::spawn(async move {
            runner
                .claim_query_job(&format!("runner-{index}"), TTL)
                .await
        }));
    }
    let mut leases = Vec::new();
    for task in tasks {
        if let Some(lease) = task.await.expect("claim task").expect("claim") {
            leases.push(lease);
        }
    }
    leases
}

async fn next_notification(listener: &mut PgListener) -> PgNotification {
    tokio::time::timeout(Duration::from_secs(10), listener.recv())
        .await
        .expect("a notification within 10 seconds")
        .expect("receive a notification")
}

#[tokio::test]
async fn a_queued_job_is_leased_renewed_and_completed() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let project = project(&control, 4).await;
    let job = enqueue(&control, project).await;
    assert_eq!(job.state, QueryJobState::Queued);
    assert_eq!(job.attempts, 0);
    assert_eq!(job.insight, insight());

    let mut lease = lease(&control, "runner-a", TTL).await;
    assert_eq!(
        (lease.job_id, lease.project_id, lease.attempt),
        (job.id, project, 1)
    );
    assert!(lease.query_id.starts_with("turmeric-"));
    let leased = control.query_job(project, job.id).await.expect("read");
    assert_eq!(leased.state, QueryJobState::Running);
    assert_eq!(leased.lease_owner.as_deref(), Some("runner-a"));
    assert_eq!(leased.ch_query_id.as_deref(), Some(lease.query_id.as_str()));
    assert!(leased.orphan_query_id.is_none());

    control
        .renew_query_lease(&mut lease, TTL)
        .await
        .expect("the holder renews");
    let done = control
        .complete_query_job(lease, QueryOutcome::Succeeded(json!({"rows": 2})))
        .await
        .expect("the holder completes");
    assert_eq!(done.state, QueryJobState::Succeeded);
    assert_eq!(done.result, Some(json!({"rows": 2})));
    assert!(done.error.is_none());
    assert!(done.lease_owner.is_none());
    assert!(done.finished_at.is_some());
    assert!(
        try_lease(&control, "runner-a", TTL).await.is_none(),
        "a finished job is never leased again"
    );
}

#[tokio::test]
async fn failed_jobs_store_an_rfc9457_problem() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let project = project(&control, 4).await;
    let job = enqueue(&control, project).await;
    let lease = lease(&control, "runner-a", TTL).await;
    let failed = control
        .complete_query_job(
            lease,
            QueryOutcome::Failed(QueryProblem::new(
                "execution_failed",
                "Query execution failed",
                500,
                "ClickHouse rejected the query",
            )),
        )
        .await
        .expect("the holder completes");
    assert_eq!(failed.id, job.id);
    assert_eq!(failed.state, QueryJobState::Failed);
    assert!(failed.result.is_none());
    let problem = failed.error.expect("a failed job has a problem");
    assert_eq!(problem["type"], "urn:turmeric:query-job:execution_failed");
    assert_eq!(problem["status"], 500);
    assert_eq!(problem["detail"], "ClickHouse rejected the query");
}

#[tokio::test]
async fn results_are_bounded_by_their_compact_json_size() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let project = project(&control, 4).await;

    // A string's compact JSON is its length plus two quote bytes.
    let at_limit = Value::String("a".repeat(MAX_RESULT_BYTES - 2));
    enqueue(&control, project).await;
    let lease_at_limit = lease(&control, "runner-a", TTL).await;
    let stored = control
        .complete_query_job(lease_at_limit, QueryOutcome::Succeeded(at_limit.clone()))
        .await
        .expect("a result at the limit is stored");
    assert_eq!(stored.state, QueryJobState::Succeeded);
    assert_eq!(stored.result, Some(at_limit));

    enqueue(&control, project).await;
    let lease_over = lease(&control, "runner-a", TTL).await;
    let over = Value::String("a".repeat(MAX_RESULT_BYTES - 1));
    let refused = control
        .complete_query_job(lease_over, QueryOutcome::Succeeded(over))
        .await
        .expect("an oversize result completes the job as failed");
    assert_eq!(refused.state, QueryJobState::Failed);
    assert!(refused.result.is_none());
    let problem = refused.error.expect("a problem");
    assert_eq!(problem["type"], "urn:turmeric:query-job:result_too_large");
    assert_eq!(problem["status"], 422);
}

#[tokio::test]
async fn cancelling_a_running_attempt_keeps_its_query_until_it_is_killed() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let project = project(&control, 4).await;
    let job = enqueue(&control, project).await;
    let mut lease = lease(&control, "runner-a", SHORT_TTL).await;

    let cancelled = control
        .cancel_query_job(project, job.id)
        .await
        .expect("cancel a running job");
    assert_eq!(cancelled.state, QueryJobState::Cancelled);
    assert!(cancelled.lease_owner.is_none());
    assert!(cancelled.finished_at.is_some());
    assert_eq!(
        cancelled.orphan_query_id.as_deref(),
        Some(lease.query_id.as_str()),
        "the running query's identity is kept for the kill"
    );

    let again = control
        .cancel_query_job(project, job.id)
        .await
        .expect("cancelling a cancelled job is not an error");
    assert_eq!(again.state, QueryJobState::Cancelled);
    assert_eq!(again.orphan_query_id, cancelled.orphan_query_id);

    assert!(matches!(
        control.renew_query_lease(&mut lease, TTL).await,
        Err(Error::LeaseLost)
    ));
    assert!(matches!(
        control
            .complete_query_job(lease, QueryOutcome::Succeeded(json!(1)))
            .await,
        Err(Error::LeaseLost)
    ));
    let stored = control.query_job(project, job.id).await.expect("read");
    assert_eq!(stored.state, QueryJobState::Cancelled);
    assert!(stored.result.is_none());

    // Fenced: the orphan is neither listed nor acknowledgeable yet.
    assert!(
        control
            .next_orphan_query()
            .await
            .expect("read orphans")
            .is_none(),
        "an orphan is not listed before its fence"
    );
    let early = OrphanQuery {
        job_id: job.id,
        project_id: project,
        query_id: cancelled.orphan_query_id.clone().expect("an orphan id"),
    };
    assert!(
        !control
            .acknowledge_orphan_query(&early)
            .await
            .expect("acknowledge during the fence"),
        "an orphan is not acknowledged before its fence"
    );
    assert!(
        try_lease(&control, "runner-b", TTL).await.is_none(),
        "a cancelled job is never leased"
    );

    // The fence runs from the lease's expiry, at most one lease TTL after cancel.
    let fence = SHORT_TTL + TEST_ORPHAN_FENCE;
    tokio::time::sleep(fence + Duration::from_millis(500)).await;
    let orphan = control
        .next_orphan_query()
        .await
        .expect("read orphans")
        .expect("the running query is an orphan once fenced");
    assert_eq!(
        orphan,
        OrphanQuery {
            job_id: job.id,
            project_id: project,
            query_id: cancelled.orphan_query_id.clone().expect("an orphan id"),
        }
    );
    assert!(
        control
            .acknowledge_orphan_query(&orphan)
            .await
            .expect("acknowledge the kill"),
        "the first acknowledgement clears the orphan"
    );
    assert!(
        !control
            .acknowledge_orphan_query(&orphan)
            .await
            .expect("a second acknowledgement"),
        "a second acknowledgement changes nothing"
    );
    assert!(
        control
            .next_orphan_query()
            .await
            .expect("read orphans")
            .is_none()
    );
}

#[tokio::test]
async fn cancelling_a_queued_job_is_idempotent_and_leaves_nothing_to_kill() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let project = project(&control, 4).await;
    let job = enqueue(&control, project).await;

    let cancelled = control
        .cancel_query_job(project, job.id)
        .await
        .expect("cancel a queued job");
    assert_eq!(cancelled.state, QueryJobState::Cancelled);
    assert!(cancelled.orphan_query_id.is_none());
    let again = control
        .cancel_query_job(project, job.id)
        .await
        .expect("cancelling again is not an error");
    assert_eq!(again, cancelled);
    assert!(try_lease(&control, "runner-a", TTL).await.is_none());
    assert!(
        control
            .next_orphan_query()
            .await
            .expect("read orphans")
            .is_none()
    );
}

#[tokio::test]
async fn a_finished_job_cannot_be_cancelled() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let project = project(&control, 4).await;
    let job = enqueue(&control, project).await;
    let lease = lease(&control, "runner-a", TTL).await;
    control
        .complete_query_job(lease, QueryOutcome::Succeeded(json!(1)))
        .await
        .expect("complete");

    let refused = control
        .cancel_query_job(project, job.id)
        .await
        .expect_err("a succeeded job cannot be cancelled");
    assert!(matches!(refused, Error::Conflict(_)), "{refused}");
    let stored = control.query_job(project, job.id).await.expect("read");
    assert_eq!(stored.state, QueryJobState::Succeeded);
}

#[tokio::test]
async fn jobs_are_scoped_to_their_project_and_validated() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let owner = project(&control, 4).await;
    let other = project(&control, 4).await;
    let job = enqueue(&control, owner).await;

    assert!(matches!(
        control.query_job(other, job.id).await,
        Err(Error::NotFound("query job"))
    ));
    assert!(matches!(
        control.cancel_query_job(other, job.id).await,
        Err(Error::NotFound("query job"))
    ));
    assert_eq!(
        control.query_job(owner, job.id).await.expect("read").state,
        QueryJobState::Queued
    );
    let unknown = control
        .enqueue_query_job(NewQueryJob {
            project_id: Uuid::new_v4(),
            principal: "member:test".into(),
            insight: insight(),
        })
        .await;
    assert!(matches!(unknown, Err(Error::NotFound("project"))));
    for rejected in [
        NewQueryJob {
            project_id: owner,
            principal: "member:test".into(),
            insight: json!([1]),
        },
        NewQueryJob {
            project_id: owner,
            principal: "  ".into(),
            insight: insight(),
        },
        NewQueryJob {
            project_id: owner,
            principal: "member:test".into(),
            insight: json!({"pad": "x".repeat(64 * 1024)}),
        },
    ] {
        assert!(matches!(
            control.enqueue_query_job(rejected).await,
            Err(Error::Invalid(_))
        ));
    }
}

#[tokio::test]
async fn an_expired_lease_is_fenced_and_its_query_is_killed_before_another_attempt() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let project = project(&control, 4).await;
    let job = enqueue(&control, project).await;
    let mut stale = lease(&control, "runner-a", SHORT_TTL).await;

    // runner-a stops renewing, as a crashed runner does.
    tokio::time::sleep(PAST_EXPIRY).await;
    assert!(matches!(
        control.renew_query_lease(&mut stale, TTL).await,
        Err(Error::LeaseLost)
    ));
    // The next claim recovers the expiry. The orphan keeps the job unleasable.
    assert!(try_lease(&control, "runner-b", TTL).await.is_none());
    let expired = control.query_job(project, job.id).await.expect("read");
    assert_eq!(expired.state, QueryJobState::Queued);
    assert_eq!(expired.attempts, 1);
    assert!(
        control
            .next_orphan_query()
            .await
            .expect("read orphans")
            .is_none(),
        "the expired attempt's query is fenced"
    );
    tokio::time::sleep(TEST_ORPHAN_FENCE + Duration::from_millis(500)).await;
    let orphan = control
        .next_orphan_query()
        .await
        .expect("read orphans")
        .expect("the expired attempt's query");
    assert_eq!(orphan.query_id, stale.query_id);
    assert!(
        control
            .acknowledge_orphan_query(&orphan)
            .await
            .expect("acknowledge the kill")
    );

    let fresh_lease = lease(&control, "runner-b", TTL).await;
    assert_eq!(fresh_lease.attempt, 2);
    assert_ne!(fresh_lease.query_id, stale.query_id);
    assert!(matches!(
        control
            .complete_query_job(stale, QueryOutcome::Succeeded(json!("stale")))
            .await,
        Err(Error::LeaseLost)
    ));
    let done = control
        .complete_query_job(fresh_lease, QueryOutcome::Succeeded(json!("fresh")))
        .await
        .expect("the current holder completes");
    assert_eq!(done.state, QueryJobState::Succeeded);
    assert_eq!(done.result, Some(json!("fresh")));
    assert_eq!(done.attempts, 2);
}

#[tokio::test]
async fn a_job_whose_leases_all_expire_fails_with_a_problem() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let project = project(&control, 4).await;
    let job = enqueue(&control, project).await;

    for attempt in 1..=MAX_QUERY_ATTEMPTS as u32 {
        let leased = lease(&control, "runner-a", SHORT_TTL).await;
        assert_eq!(leased.attempt, attempt);
        tokio::time::sleep(PAST_EXPIRY).await;
        // The next claim recovers the expiry and leaves the orphan blocking.
        assert!(try_lease(&control, "runner-b", TTL).await.is_none());
        tokio::time::sleep(TEST_ORPHAN_FENCE + Duration::from_millis(500)).await;
        let orphan = control
            .next_orphan_query()
            .await
            .expect("read orphans")
            .expect("the expired attempt's query");
        assert_eq!(orphan.query_id, leased.query_id);
        assert!(
            control
                .acknowledge_orphan_query(&orphan)
                .await
                .expect("acknowledge the kill")
        );
    }

    let failed = control.query_job(project, job.id).await.expect("read");
    assert_eq!(failed.state, QueryJobState::Failed);
    assert_eq!(failed.attempts, MAX_QUERY_ATTEMPTS as u32);
    assert_eq!(
        failed.error.expect("a problem")["type"],
        "urn:turmeric:query-job:lease_expired"
    );
    assert!(try_lease(&control, "runner-b", TTL).await.is_none());
    assert!(
        control
            .next_orphan_query()
            .await
            .expect("read orphans")
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_project_cap_holds_across_concurrent_claimers() {
    let Some((url, control)) = fresh().await else {
        return;
    };
    let project = project(&control, 2).await;
    for _ in 0..10 {
        enqueue(&control, project).await;
    }

    let mut leases = concurrent_claims(&url, 8).await;
    assert_eq!(leases.len(), 2, "a cap of two admits exactly two leases");

    let finished = leases.pop().expect("two leases");
    control
        .complete_query_job(finished, QueryOutcome::Succeeded(json!(null)))
        .await
        .expect("complete");
    let refilled = concurrent_claims(&url, 4).await;
    assert_eq!(refilled.len(), 1, "a freed slot admits exactly one lease");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_global_cap_holds_across_projects_and_concurrent_claimers() {
    let Some((url, control)) = fresh().await else {
        return;
    };
    control
        .set_global_query_concurrency(3)
        .await
        .expect("set the global cap");
    assert_eq!(control.global_query_concurrency().await.expect("read"), 3);
    let mut projects = Vec::new();
    for _ in 0..3 {
        let project = project(&control, 4).await;
        enqueue(&control, project).await;
        enqueue(&control, project).await;
        projects.push(project);
    }

    let mut leases = concurrent_claims(&url, 6).await;
    assert_eq!(
        leases.len(),
        3,
        "the global cap admits exactly three leases"
    );
    let mut served: Vec<Uuid> = leases.iter().map(|lease| lease.project_id).collect();
    served.sort();
    projects.sort();
    assert_eq!(
        served, projects,
        "least-recently-served order gives each project one lease"
    );

    let finished = leases.pop().expect("three leases");
    control
        .complete_query_job(finished, QueryOutcome::Succeeded(json!(null)))
        .await
        .expect("complete");
    assert_eq!(concurrent_claims(&url, 3).await.len(), 1);
}

#[tokio::test]
async fn a_saturated_project_does_not_block_another_project() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let saturated = project(&control, 1).await;
    let waiting = project(&control, 1).await;
    let first = enqueue(&control, saturated).await;
    let second = enqueue(&control, saturated).await;
    let other = enqueue(&control, waiting).await;

    let leased_first = lease(&control, "runner-a", TTL).await;
    assert_eq!(leased_first.job_id, first.id);
    let leased_other = lease(&control, "runner-b", TTL).await;
    assert_eq!(
        leased_other.job_id, other.id,
        "the saturated project is skipped, not waited for"
    );
    assert!(
        try_lease(&control, "runner-c", TTL).await.is_none(),
        "both projects are at their caps"
    );
    assert_eq!(
        control
            .query_job(saturated, second.id)
            .await
            .expect("read")
            .state,
        QueryJobState::Queued
    );
}

#[tokio::test]
async fn projects_are_served_in_turn_least_recently_served_first() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let a = project(&control, 4).await;
    let b = project(&control, 4).await;
    for _ in 0..3 {
        enqueue(&control, a).await;
    }
    for _ in 0..3 {
        enqueue(&control, b).await;
    }

    let mut served = Vec::new();
    for _ in 0..6 {
        served.push(lease(&control, "runner-a", TTL).await.project_id);
    }
    assert_eq!(served, [a, b, a, b, a, b]);
}

#[tokio::test]
async fn enqueue_and_completion_notify_listeners() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let project = project(&control, 4).await;
    let mut listener = control.query_job_listener().await.expect("listen");

    enqueue(&control, project).await;
    let notification = next_notification(&mut listener).await;
    assert_eq!(notification.channel(), "turmeric_query_jobs");

    let lease = lease(&control, "runner-a", TTL).await;
    control
        .complete_query_job(lease, QueryOutcome::Succeeded(json!(1)))
        .await
        .expect("complete");
    next_notification(&mut listener).await;
}

#[tokio::test]
async fn settings_defaults_and_bounds_are_enforced() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    assert_eq!(
        control
            .global_query_concurrency()
            .await
            .expect("read the global cap"),
        16
    );
    let default = new_project(&control, ProjectSettings::default())
        .await
        .expect("create with defaults");
    assert_eq!(
        control
            .settings(default)
            .await
            .expect("read settings")
            .max_concurrent_queries,
        4
    );
    for invalid in [0, 1001] {
        let rejected = new_project(
            &control,
            ProjectSettings {
                max_concurrent_queries: invalid,
                ..ProjectSettings::default()
            },
        )
        .await;
        assert!(matches!(rejected, Err(Error::Invalid(_))), "{invalid}");
    }
    for invalid in [0, 10_001] {
        assert!(matches!(
            control.set_global_query_concurrency(invalid).await,
            Err(Error::Invalid(_))
        ));
    }
}

#[tokio::test]
async fn text_postgres_cannot_store_is_refused_or_failed_cleanly() {
    let Some((_, control)) = fresh().await else {
        return;
    };
    let project = project(&control, 4).await;
    let refused = control
        .enqueue_query_job(NewQueryJob {
            project_id: project,
            principal: "member:test".into(),
            insight: json!({"name": "a\u{0}b"}),
        })
        .await;
    assert!(matches!(refused, Err(Error::Invalid(_))), "{refused:?}");

    enqueue(&control, project).await;
    let leased = lease(&control, "runner-a", TTL).await;
    let failed = control
        .complete_query_job(leased, QueryOutcome::Succeeded(json!({"rows": ["x\u{0}"]})))
        .await
        .expect("a result jsonb cannot store completes the job as failed");
    assert_eq!(failed.state, QueryJobState::Failed);
    assert!(failed.result.is_none());
    assert_eq!(
        failed.error.expect("a problem")["type"],
        "urn:turmeric:query-job:result_not_storable"
    );

    enqueue(&control, project).await;
    let leased = lease(&control, "runner-a", TTL).await;
    let detailed = control
        .complete_query_job(
            leased,
            QueryOutcome::Failed(QueryProblem::new(
                "execution_failed",
                "Query execution failed",
                500,
                "bad\u{0}byte",
            )),
        )
        .await
        .expect("a problem detail is stored");
    assert_eq!(
        detailed.error.expect("a problem")["detail"],
        "bad\u{FFFD}byte"
    );
}
