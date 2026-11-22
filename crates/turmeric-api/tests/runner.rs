//! The API-role query runner against real Postgres and ClickHouse.
//!
//! Skips unless both service URLs are set. `TURMERIC_REQUIRE_SERVICES=1`
//! turns a missing URL into a failure.

use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection as _;
use turmeric_api::runner::{self, Runner};
use turmeric_chaccess::ReaderFactory;
use turmeric_control::{
    Actor, Control, NewProject, NewQueryJob, Project, ProjectSettings, QueryJobState, Role,
};
use turmeric_query::{CompileContext, Insight, QueryResult, compile_resolved};
use turmeric_telemetry::Metrics;
use uuid::Uuid;

const TTL: Duration = Duration::from_secs(30);

struct World {
    control: Control,
    admin: clickhouse::Client,
    url: String,
    ch_project_id: String,
    project_id: Uuid,
    member_id: Uuid,
    readers: ReaderFactory,
    metrics: Metrics,
}

async fn world() -> Option<World> {
    let pg = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) if required() => panic!("TURMERIC_DATABASE_URL must be set"),
        Err(_) => return None,
    };
    let ch = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => url,
        Err(_) if required() => panic!("TURMERIC_CLICKHOUSE_URL must be set"),
        Err(_) => return None,
    };
    let name = format!("trun_{}", Uuid::new_v4().simple());
    let mut admin_pg = sqlx::PgConnection::connect(&pg).await.expect("postgres");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin_pg)
        .await
        .expect("create database");
    let mut url = url::Url::parse(&pg).expect("database url");
    url.set_path(&name);
    let control = Control::connect(url.as_str()).await.expect("control");
    control.migrate().await.expect("migrate");
    let suffix = Uuid::new_v4().simple().to_string();
    let ch_project_id = format!("qr{suffix}")[..16].to_string();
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
                ch_project_id: ch_project_id.clone(),
                origins: vec!["https://a.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .expect("project");
    let admin = turmeric_store::client(&ch, "default", "");
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("ch schema");
    let project = Project {
        id: created.project.id,
        org_id: org.id,
        slug: created.project.slug.clone(),
        name: created.project.name.clone(),
        ch_project_id: ch_project_id.clone(),
        version: created.project.version,
        managed_by: created.project.managed_by.clone(),
        created_at: created.project.created_at,
    };
    let credentials = turmeric_chaccess::ensure_project(&admin, &project)
        .await
        .expect("reader user");
    let member = control
        .add_member(
            org.id,
            "runner",
            "runner@example.test",
            Role::Viewer,
            &Actor::Platform,
        )
        .await
        .expect("member");
    let manifest = turmeric_chaccess::ReaderManifest::parse(
        json!({"version": 2, "projects": {ch_project_id.clone(): {"password": credentials.password}}, "restricted": {}})
            .to_string()
            .as_bytes(),
    )
    .expect("manifest");
    Some(World {
        control,
        admin,
        url: ch.clone(),
        ch_project_id,
        project_id: created.project.id,
        member_id: member.id,
        readers: ReaderFactory::new(ch, manifest),
        metrics: Metrics::in_memory(),
    })
}

fn required() -> bool {
    std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1")
}

fn runner(world: &World) -> Runner {
    runner_with(world, world.admin.clone())
}

fn runner_with(world: &World, writer: clickhouse::Client) -> Runner {
    Runner::new(
        world.control.clone(),
        writer,
        world.readers.clone(),
        world.metrics.clone(),
        "api-test",
        TTL,
    )
}

fn trends(event: &str) -> Value {
    json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "interval": "day",
        "insight": {"kind": "trends", "series": [{"source": "event", "name": event, "math": {"type": "total"}}], "display": "line"}
    })
}
fn funnel() -> Value {
    json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "interval": "day",
        "insight": {
            "kind": "funnels",
            "steps": [
                {"source": "event", "name": "view"},
                {"source": "event", "name": "buy"}
            ],
            "order": "ordered",
            "conversion_window": {"count": 1, "unit": "day"}
        }
    })
}

async fn seed(world: &World, event: &str) {
    world
        .admin
        .query(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             VALUES (?, generateUUIDv4(), ?, 'person', 'session', toDateTime64('2026-03-29 12:00:00', 3, 'UTC'), '{}', '{}', toDateTime('2099-01-01 00:00:00'))",
        )
        .bind(&world.ch_project_id)
        .bind(event)
        .execute()
        .await
        .expect("seed");
}

async fn enqueue(world: &World, insight: Value) -> Uuid {
    world
        .control
        .enqueue_query_job(NewQueryJob {
            project_id: world.project_id,
            principal: format!("member:{}", world.member_id),
            insight,
        })
        .await
        .expect("enqueue")
        .id
}

/// Starts a scan with `query_id` that outlives the test. The admin user runs
/// it, so only a kill ends it.
fn spawn_long_query(admin: &clickhouse::Client, query_id: &str) {
    let admin = admin.clone();
    let query_id = query_id.to_owned();
    tokio::spawn(async move {
        let _ = admin
            .query("SELECT sum(sipHash64(number)) FROM numbers(100000000000) FORMAT Null")
            .with_setting("query_id", query_id)
            .execute()
            .await;
    });
}

/// Waits until `system.processes` lists `query_id`, so a kill has a target.
async fn wait_until_listed(runner: &Runner, query_id: &str) {
    let started = Instant::now();
    while !runner::query_running(runner, query_id).await {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the query never appeared"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A writer holding `grant` and nothing else, for the kill and list checks.
/// Returns its user name so the caller can drop it.
async fn weak_writer(world: &World, grant: Option<&str>) -> (String, clickhouse::Client) {
    let user = format!("weak_{}", Uuid::new_v4().simple());
    let password = format!("pw_{}", Uuid::new_v4().simple());
    world
        .admin
        .query(&format!("CREATE USER {user} IDENTIFIED BY '{password}'"))
        .execute()
        .await
        .expect("weak user");
    if let Some(grant) = grant {
        world
            .admin
            .query(&format!("GRANT {grant} TO {user}"))
            .execute()
            .await
            .expect("grant");
    }
    let client = clickhouse::Client::default()
        .with_url(&world.url)
        .with_user(&user)
        .with_password(&password);
    (user, client)
}

#[tokio::test]
async fn persisted_result_equals_a_direct_compile() {
    let Some(world) = world().await else { return };
    seed(&world, "view").await;
    let insight = trends("view");
    let job_id = enqueue(&world, insight.clone()).await;
    let lease = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .expect("claim")
        .expect("a lease");
    assert_eq!(lease.job_id, job_id);
    let stored = runner::execute_lease(&runner(&world), lease)
        .await
        .expect("executed");
    assert_eq!(stored.state, QueryJobState::Succeeded);

    let reader = world
        .readers
        .project_capability(&world.ch_project_id)
        .expect("reader");
    let parsed: Insight = serde_json::from_value(insight).unwrap();
    let direct = compile_resolved(
        reader.client(),
        &parsed,
        CompileContext {
            project_id: &world.ch_project_id,
            timezone: "UTC",
            now: chrono::Utc::now(),
            test_account_filters: &[],
            leaf: Default::default(),
        },
    )
    .await
    .expect("compile")
    .execute(reader.client())
    .await
    .expect("direct");
    let QueryResult::Trends(direct) = direct else {
        panic!("expected trends");
    };
    let persisted = stored.result.expect("result");
    assert_eq!(persisted["series"][0]["label"], "view");
    assert_eq!(
        persisted["series"][0]["buckets"][0]["value"],
        serde_json::to_value(&direct.series[0].buckets[0].value).unwrap()
    );
    let snapshot = world.metrics.snapshot();
    let (count, _) = snapshot.histogram(
        "turmeric.query.job.run_duration",
        &[("outcome", "succeeded")],
    );
    assert!(count >= 1);
}

#[tokio::test]
async fn a_reader_sees_only_its_project() {
    let Some(world) = world().await else { return };
    seed(&world, "view").await;
    // A second project's row must not change the first project's result.
    world
        .admin
        .query(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             VALUES ('other-project', generateUUIDv4(), 'view', 'person', 'session', toDateTime64('2026-03-29 12:00:00', 3, 'UTC'), '{}', '{}', toDateTime('2099-01-01 00:00:00'))",
        )
        .execute()
        .await
        .expect("foreign seed");
    let job_id = enqueue(&world, trends("view")).await;
    let lease = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap()
        .unwrap();
    let stored = runner::execute_lease(&runner(&world), lease).await.unwrap();
    assert_eq!(stored.id, job_id);
    assert_eq!(
        stored.result.unwrap()["series"][0]["buckets"][0]["value"],
        1
    );
}

#[tokio::test]
async fn an_unsupported_feature_fails_as_a_problem() {
    let Some(world) = world().await else { return };
    let insight = json!({
        "version": 1,
        "date_range": {"type": "relative", "count": 7, "unit": "day"},
        "interval": "day",
        "insight": {
            "kind": "retention",
            "start": {"source": "event", "name": "view"},
            "returning": {"source": "event", "name": "view"},
            "unit": "day",
            "aggregation": {"by": "group", "group_type": "company"}
        }
    });
    enqueue(&world, insight).await;
    let lease = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap()
        .unwrap();
    let stored = runner::execute_lease(&runner(&world), lease).await.unwrap();
    assert_eq!(stored.state, QueryJobState::Failed);
    let error = stored.error.expect("problem");
    assert_eq!(error["code"], "unsupported-feature");
    assert_eq!(error["type"], "urn:turmeric:query-job:unsupported-feature");
    assert!(
        error["detail"]
            .as_str()
            .unwrap()
            .contains("group aggregation (no group store yet)")
    );
}

#[tokio::test]
async fn a_scan_violation_persists_a_problem() {
    let Some(world) = world().await else { return };
    // The shared profile caps a billion rows and `readonly = 1` refuses a
    // per-query SETTINGS clause. This user has its own one-row cap and
    // `readonly = 2`, so the compiled insight query is what exceeds it.
    let user = format!("scan_{}", Uuid::new_v4().simple());
    let password = format!("pw_{}", Uuid::new_v4().simple());
    world
        .admin
        .query(&format!(
            "CREATE USER {user} IDENTIFIED BY '{password}' SETTINGS readonly = 2, max_rows_to_read = 1"
        ))
        .execute()
        .await
        .expect("scan user");
    world
        .admin
        .query(&format!("GRANT SELECT ON turmeric.* TO {user}"))
        .execute()
        .await
        .expect("grant");
    let limited = clickhouse::Client::default()
        .with_url(&world.url)
        .with_user(&user)
        .with_password(&password);
    for _ in 0..5 {
        seed(&world, "view").await;
    }
    enqueue(&world, trends("view")).await;
    let lease = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap()
        .unwrap();
    let stored = runner::execute_lease_with(&runner(&world), lease, Some(limited))
        .await
        .unwrap();
    let _ = world
        .admin
        .query(&format!("DROP USER {user}"))
        .execute()
        .await;
    assert_eq!(stored.state, QueryJobState::Failed);
    let error = stored.error.expect("problem");
    assert_eq!(error["type"], "urn:turmeric:query-job:scan_limit");
    assert_eq!(error["status"], 422);
    assert_eq!(error["code"], "scan_limit");
    assert!(!error["detail"].as_str().unwrap_or("").contains("view"));
}

#[tokio::test]
async fn cancelling_a_slow_query_removes_it_from_system_processes() {
    let Some(world) = world().await else { return };
    let id = format!("turmeric-{}", Uuid::new_v4().simple());
    spawn_long_query(&world.admin, &id);
    let executor = runner(&world);
    wait_until_listed(&executor, &id).await;
    assert!(
        runner::kill_query(&executor, &id).await,
        "the kill is confirmed"
    );
    assert!(!runner::query_running(&executor, &id).await);
}

#[tokio::test]
async fn a_cancelled_lease_does_not_leave_a_query_running() {
    let Some(world) = world().await else { return };
    seed(&world, "view").await;
    enqueue(&world, trends("view")).await;
    let lease = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap()
        .unwrap();
    let id = lease.query_id.clone();
    world
        .control
        .cancel_query_job(world.project_id, lease.job_id)
        .await
        .unwrap();
    let stored = runner::execute_lease(&runner(&world), lease).await.unwrap();
    assert_eq!(stored.state, QueryJobState::Cancelled);
    assert!(!runner::query_running(&runner(&world), &id).await);
    assert!(stored.result.is_none());
}

#[tokio::test]
async fn an_expired_attempt_is_killed_before_it_can_be_reclaimed() {
    let Some(world) = world().await else { return };
    enqueue(&world, trends("view")).await;
    let lease = world
        .control
        .claim_query_job("api-test", Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    let id = lease.query_id.clone();
    spawn_long_query(&world.admin, &id);
    wait_until_listed(&runner(&world), &id).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    // The recovering claim fences the expired attempt before granting anything.
    let next = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap();
    assert!(next.is_none(), "an orphaned attempt must not be re-leased");
    tokio::time::sleep(turmeric_control::ORPHAN_FENCE + Duration::from_millis(500)).await;
    runner::acknowledge_orphans(&runner(&world)).await.unwrap();
    assert!(!runner::query_running(&runner(&world), &id).await);
    let again = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap();
    assert!(
        again.is_some(),
        "the job is leasable once the orphan is killed"
    );
}

#[tokio::test]
async fn an_orphan_the_writer_cannot_confirm_stays_fenced() {
    let Some(world) = world().await else { return };
    enqueue(&world, trends("view")).await;
    let lease = world
        .control
        .claim_query_job("api-test", Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    let id = lease.query_id.clone();
    spawn_long_query(&world.admin, &id);
    wait_until_listed(&runner(&world), &id).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let fenced = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap();
    assert!(fenced.is_none(), "the expired attempt fences its job");
    tokio::time::sleep(turmeric_control::ORPHAN_FENCE + Duration::from_millis(500)).await;
    // Acknowledging frees the job, so an orphan is acknowledged only after a
    // confirmed kill. A writer without `KILL QUERY`, or one that cannot list
    // the queries, must leave the orphan in place.
    for grant in [Some("SELECT ON system.processes"), None] {
        let (user, writer) = weak_writer(&world, grant).await;
        runner::acknowledge_orphans(&runner_with(&world, writer))
            .await
            .unwrap();
        assert!(
            world.control.next_orphan_query().await.unwrap().is_some(),
            "an unconfirmed kill keeps the orphan"
        );
        let _ = world
            .admin
            .query(&format!("DROP USER {user}"))
            .execute()
            .await;
    }
    assert!(
        runner::query_running(&runner(&world), &id).await,
        "the refused kills leave the query running"
    );
    runner::acknowledge_orphans(&runner(&world)).await.unwrap();
    assert!(!runner::query_running(&runner(&world), &id).await);
    assert!(world.control.next_orphan_query().await.unwrap().is_none());
    let leased = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap();
    assert!(
        leased.is_some(),
        "the job is leasable once the kill is confirmed"
    );
}

#[tokio::test]
async fn caps_still_skip_a_saturated_project_while_the_runner_holds_a_lease() {
    let Some(world) = world().await else { return };
    world.control.set_global_query_concurrency(1).await.unwrap();
    enqueue(&world, trends("view")).await;
    enqueue(&world, funnel()).await;
    let first = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap();
    assert!(first.is_some());
    let second = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap();
    assert!(
        second.is_none(),
        "the global cap holds while the first lease runs"
    );
    let _ = runner::execute_lease(&runner(&world), first.unwrap())
        .await
        .unwrap();
    let second = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap();
    assert!(
        second.is_some(),
        "the slot frees when the attempt completes"
    );
}

#[tokio::test]
async fn telemetry_counts_rows_read_for_a_succeeded_attempt() {
    let Some(world) = world().await else { return };
    seed(&world, "view").await;
    enqueue(&world, trends("view")).await;
    let lease = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .unwrap()
        .unwrap();
    runner::execute_lease(&runner(&world), lease).await.unwrap();
    let snapshot = world.metrics.snapshot();
    let (queued, _) = snapshot.histogram(
        "turmeric.query.job.queued_duration",
        &[("outcome", "succeeded")],
    );
    let (ran, _) = snapshot.histogram(
        "turmeric.query.job.run_duration",
        &[("outcome", "succeeded")],
    );
    assert!(queued >= 1);
    assert!(ran >= 1);
    assert!(
        snapshot.counter("turmeric.query.job.rows_read", &[]) >= 1,
        "the seeded row is read"
    );
}

/// Compiles `insight` for the world's project the way the runner does.
async fn compile_world(world: &World, insight: Value) -> turmeric_query::Compiled {
    let reader = world
        .readers
        .project_capability(&world.ch_project_id)
        .expect("reader");
    let parsed: Insight = serde_json::from_value(insight).expect("insight");
    compile_resolved(
        reader.client(),
        &parsed,
        CompileContext {
            project_id: &world.ch_project_id,
            timezone: "UTC",
            now: chrono::Utc::now(),
            test_account_filters: &[],
            leaf: Default::default(),
        },
    )
    .await
    .expect("compile")
}

#[tokio::test]
async fn a_start_after_the_lease_deadline_is_refused_before_it_registers() {
    let Some(world) = world().await else { return };
    seed(&world, "view").await;
    enqueue(&world, trends("view")).await;
    let lease = world
        .control
        .claim_query_job("api-test", Duration::from_secs(1))
        .await
        .expect("claim")
        .expect("a lease");
    let id = lease.query_id.clone();
    let deadline = lease.expires_at;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let compiled = compile_world(&world, trends("view")).await;
    let reader = world
        .readers
        .project_capability(&world.ch_project_id)
        .expect("reader");
    let error = compiled
        .execute_measured(
            reader.client(),
            Some(id.as_str()),
            None,
            Some(deadline),
            None,
        )
        .await
        .expect_err("a start after the deadline is refused");
    assert!(
        turmeric_query::is_lease_expired(&error),
        "the guard names the expired lease"
    );
    assert!(
        !runner::query_running(&runner(&world), &id).await,
        "the refused query never registers"
    );
}

#[tokio::test]
async fn a_start_before_the_deadline_matches_an_unguarded_run() {
    let Some(world) = world().await else { return };
    seed(&world, "view").await;
    let reader = world
        .readers
        .project_capability(&world.ch_project_id)
        .expect("reader");
    let deadline = chrono::Utc::now() + chrono::Duration::minutes(10);
    for insight in [trends("view"), funnel()] {
        let compiled = compile_world(&world, insight).await;
        let mut judged = false;
        for _ in 0..3 {
            let first = compiled
                .execute_measured(reader.client(), None, None, None, None)
                .await
                .expect("unguarded");
            let guarded = compiled
                .execute_measured(reader.client(), None, None, Some(deadline), None)
                .await
                .expect("guarded");
            let second = compiled
                .execute_measured(reader.client(), None, None, None, None)
                .await
                .expect("unguarded again");
            assert_eq!(guarded.result, first.result, "the guard changes no result");
            assert!(guarded.read_rows.is_some(), "the summary is present");
            // `events` is shared by every suite in the workspace, so a merge
            // another suite triggers can change how many granules this
            // project-filtered scan reads between two executions. The count
            // is only decidable when two unguarded runs agree; under that
            // stability the guarded run must read exactly the same rows, so
            // the guard's own `system.one` row is provably not counted.
            if first.read_rows == second.read_rows {
                assert_eq!(
                    guarded.read_rows, first.read_rows,
                    "the guard's own row is not counted"
                );
                judged = true;
                break;
            }
        }
        assert!(
            judged,
            "read_rows never stabilized; the guard row count is not decidable"
        );
    }
}

#[tokio::test]
async fn a_late_start_holds_its_slot_until_the_fence_kills_it() {
    let Some(world) = world().await else { return };
    world
        .control
        .set_global_query_concurrency(1)
        .await
        .expect("one global slot");
    enqueue(&world, trends("view")).await;
    let waiting = enqueue(&world, funnel()).await;
    let lease = world
        .control
        .claim_query_job("api-test", Duration::from_secs(1))
        .await
        .expect("claim")
        .expect("a lease");
    let id = lease.query_id.clone();
    world
        .control
        .cancel_query_job(world.project_id, lease.job_id)
        .await
        .expect("cancel");
    // A start that beat the lease deadline registers after the cancellation.
    spawn_long_query(&world.admin, &id);
    wait_until_listed(&runner(&world), &id).await;
    assert!(
        world
            .control
            .claim_query_job("api-test", TTL)
            .await
            .expect("claim")
            .is_none(),
        "the orphan holds the only global slot"
    );
    runner::acknowledge_orphans(&runner(&world))
        .await
        .expect("drain");
    assert!(
        runner::query_running(&runner(&world), &id).await,
        "a fenced orphan is neither killed nor acknowledged"
    );
    // The fence runs from the lease's expiry, at most one lease TTL after cancel.
    let fence = Duration::from_secs(1) + turmeric_control::ORPHAN_FENCE;
    tokio::time::sleep(fence + Duration::from_millis(500)).await;
    runner::acknowledge_orphans(&runner(&world))
        .await
        .expect("drain");
    assert!(
        !runner::query_running(&runner(&world), &id).await,
        "the late start is killed once its fence passes"
    );
    let next = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .expect("claim")
        .expect("the freed slot");
    assert_eq!(next.job_id, waiting);
}

#[tokio::test]
async fn a_cancelled_attempt_is_counted_once_across_runners() {
    let Some(world) = world().await else { return };
    enqueue(&world, trends("view")).await;
    let lease = world
        .control
        .claim_query_job("api-test", Duration::from_secs(1))
        .await
        .expect("claim")
        .expect("a lease");
    world
        .control
        .cancel_query_job(world.project_id, lease.job_id)
        .await
        .expect("cancel");
    // The holder finds its lease gone before it starts anything.
    let stored = runner::execute_lease(&runner(&world), lease)
        .await
        .expect("executed");
    assert_eq!(stored.state, QueryJobState::Cancelled);
    // The fence runs from the lease's expiry, at most one lease TTL after cancel.
    let fence = Duration::from_secs(1) + turmeric_control::ORPHAN_FENCE;
    tokio::time::sleep(fence + Duration::from_millis(500)).await;
    // Two replicas drain the same orphan at once; one acknowledgement clears it.
    let primary = runner(&world);
    let replica = runner_with(&world, world.admin.clone());
    let (first, second) = tokio::join!(
        runner::acknowledge_orphans(&primary),
        runner::acknowledge_orphans(&replica),
    );
    first.expect("drain");
    second.expect("drain");
    let snapshot = world.metrics.snapshot();
    assert_eq!(snapshot.counter("turmeric.query.job.cancelled", &[]), 1);
    let (lost, _) = snapshot.histogram(
        "turmeric.query.job.run_duration",
        &[("outcome", "lease_lost")],
    );
    assert_eq!(lost, 1, "the holder's lost attempt is timed once");
}

#[tokio::test]
async fn a_value_containing_the_guard_words_is_not_a_lost_lease() {
    let Some(world) = world().await else { return };
    // The compiler guards a comparison on the JSON value being a String, so the
    // regex runs only on a row whose `page` is one. Seed such a row.
    world
        .admin
        .query(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             VALUES (?, generateUUIDv4(), 'view', 'person', 'session', toDateTime64('2026-03-29 12:00:00', 3, 'UTC'), '{\"page\":\"home\"}', '{}', toDateTime('2099-01-01 00:00:00'))",
        )
        .bind(&world.ch_project_id)
        .execute()
        .await
        .expect("seed a string property");
    // A pattern that does not compile fails during execution, and ClickHouse
    // quotes the substituted pattern in that error. The words are the value.
    let mut insight = trends("view");
    insight["filters"] = json!([{
        "source": "event",
        "key": "page",
        "operator": "regex",
        "values": [{"type": "string", "value": "lease expired ["}]
    }]);
    enqueue(&world, insight).await;
    let lease = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .expect("claim")
        .expect("a lease");
    let stored = runner::execute_lease(&runner(&world), lease)
        .await
        .expect("executed");
    assert_eq!(stored.state, QueryJobState::Failed);
    let error = stored.error.expect("problem");
    assert_eq!(error["code"], "query_failed");
    let (lost, _) = world.metrics.snapshot().histogram(
        "turmeric.query.job.run_duration",
        &[("outcome", "lease_lost")],
    );
    assert_eq!(lost, 0, "the words in the value are not the guard");
}

#[tokio::test]
async fn a_value_shaped_like_the_guard_refusal_is_not_a_lost_lease() {
    let Some(world) = world().await else { return };
    world
        .admin
        .query(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             VALUES (?, generateUUIDv4(), 'view', 'person', 'session', toDateTime64('2026-03-29 12:00:00', 3, 'UTC'), '{\"page\":\"home\"}', '{}', toDateTime('2099-01-01 00:00:00'))",
        )
        .bind(&world.ch_project_id)
        .execute()
        .await
        .expect("seed a string property");
    // The pattern is a value, and ClickHouse echoes it in the body of a regex
    // error that begins `Code: 427`. The body then also contains the guard's
    // full message. Only a refusal that begins with the guard's message is the
    // guard, so this job must fail rather than end as a lost lease.
    let spoof = "Code: 395. DB::Exception: lease expired: while executing 'FUNCTION throwIf(";
    let mut insight = trends("view");
    insight["filters"] = json!([{
        "source": "event",
        "key": "page",
        "operator": "regex",
        "values": [{"type": "string", "value": format!("{spoof} [")}]
    }]);
    enqueue(&world, insight).await;
    let lease = world
        .control
        .claim_query_job("api-test", TTL)
        .await
        .expect("claim")
        .expect("a lease");
    let stored = runner::execute_lease(&runner(&world), lease)
        .await
        .expect("executed");
    assert_eq!(stored.state, QueryJobState::Failed);
    let error = stored.error.expect("problem");
    assert_eq!(error["code"], "query_failed");
    let (lost, _) = world.metrics.snapshot().histogram(
        "turmeric.query.job.run_duration",
        &[("outcome", "lease_lost")],
    );
    assert_eq!(lost, 0, "a value cannot forge the guard's refusal");
}

/// Polls a job until it reaches `state`, failing after a generous hang
/// watchdog. This is not a latency bound: job execution time is measured
/// nowhere here.
async fn wait_until_state(world: &World, job_id: Uuid, state: QueryJobState) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let job = world
            .control
            .query_job(world.project_id, job_id)
            .await
            .expect("job");
        if job.state == state {
            return;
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

/// End-to-end smoke: the production loop claims and completes a real job.
/// The notification wake itself is asserted in `runner`'s unit tests with the
/// poll fallback held pending; this test only proves the loop does not stall,
/// so it waits for success under a generous watchdog.
#[tokio::test]
async fn run_claims_and_completes_a_real_job_from_the_queue() {
    let Some(world) = world().await else { return };
    seed(&world, "view").await;
    let first = enqueue(&world, trends("view")).await;
    let (stop, mut stop_rx) = tokio::sync::watch::channel(false);
    let executor = runner(&world);
    let handle = tokio::spawn(async move {
        executor
            .run(async move {
                let _ = stop_rx.changed().await;
            })
            .await;
    });
    // The first job is claimed as the loop starts.
    wait_until_state(&world, first, QueryJobState::Succeeded).await;
    // The loop is idle. Whether the next enqueue is noticed by the listener or
    // by the poll timeout is not this test's concern, only that it is claimed.
    let second = enqueue(&world, trends("view")).await;
    wait_until_state(&world, second, QueryJobState::Succeeded).await;
    let _ = stop.send(true);
    let _ = handle.await;
}
