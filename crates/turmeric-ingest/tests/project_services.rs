//! Project routing, key lifecycle and origin isolation against Postgres.
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use futures_util::FutureExt as _;
use std::{
    future::Future,
    panic::{AssertUnwindSafe, resume_unwind},
    sync::Arc,
    time::{Duration, Instant},
};
use tower::ServiceExt;
use turmeric_control::{Actor, Control, NewProject, ProjectCache, ProjectPatch, ProjectSettings};
use turmeric_ingest::{
    batch_quota::Adapter,
    handler::{AppState, router},
    pipeline::Limits,
    quota::{Clock, Evaluator, Unlimited, UtcClock},
    replay_quota::Adapter as ReplayAdapter,
    retention::Retention,
};
use turmeric_token::{Claims, mint};
use uuid::Uuid;

/// Batch and replay admission on the real adapters with an unlimited,
/// in-memory source, so every request runs the production admission path.
fn unlimited_adapters(metrics: turmeric_telemetry::Metrics) -> (Arc<Adapter>, Arc<ReplayAdapter>) {
    let clock: Arc<dyn Clock> = Arc::new(UtcClock);
    let evaluator = Arc::new(Evaluator::new(Arc::new(Unlimited), clock.clone()));
    let retention = Arc::new(Retention::new(1 << 20, metrics));
    (
        Arc::new(Adapter::new(
            evaluator.clone(),
            clock.clone(),
            retention.clone(),
        )),
        Arc::new(ReplayAdapter::new(evaluator, clock, retention)),
    )
}

async fn post(
    app: &axum::Router,
    token: &str,
    origin: &str,
) -> (StatusCode, Vec<u8>, Option<String>) {
    let response = app.clone().oneshot(Request::builder().method("POST")
        .uri(format!("/_turmeric/e?t={token}")).header(header::ORIGIN, origin)
        .body(Body::from(serde_json::json!({"batch_id": Uuid::new_v4(), "sent_at": chrono::Utc::now(), "attempt": 1, "sdk": {"name": "turmeric-js", "version": "0.1.0"}, "events": []}).to_string())).unwrap()).await.unwrap();
    let status = response.status();
    let cors = response
        .headers()
        .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
        .map(|h| h.to_str().unwrap().to_owned());
    (
        status,
        to_bytes(response.into_body(), 4096).await.unwrap().to_vec(),
        cors,
    )
}

/// A fresh database on the `TURMERIC_DATABASE_URL` server: the exclusive
/// table locks in the tests below would stall every other control/ingest
/// test that shares the CI database.
///
/// The database is owned by this fixture. After `CREATE DATABASE` succeeds,
/// `DROP DATABASE ... WITH (FORCE)` is awaited before the outcome is returned,
/// including when connect or migrate fails and when `body` panics. Cleanup
/// diagnostics are appended to that failure; they never replace it. `Drop` is
/// not the cleanup path: a fire-and-forget drop would race the next test.
async fn with_isolated_database<T, F, Fut>(body: F) -> Option<T>
where
    F: FnOnce(Control, sqlx::PgPool, String) -> Fut,
    Fut: Future<Output = T>,
{
    with_isolated_database_prepared(body, |_| async {}).await
}

/// Same owner as [`with_isolated_database`], with a hook after `CREATE DATABASE`
/// and before connect/migrate. The hook is the setup-failure regression point;
/// the three cache tests pass an empty hook.
///
/// Panics are caught on this task. `Control::connect` borrows its URL for the
/// whole future, so the setup future is not `Send` and cannot move to
/// `tokio::spawn`. `catch_unwind` still lets cleanup finish before the panic
/// resumes. A cleanup error is printed, then the original payload is resumed
/// unchanged; it is not replaced by a new panic.
///
/// Returns `None` when `TURMERIC_DATABASE_URL` is unset and
/// `TURMERIC_REQUIRE_SERVICES` is unset, so local runs skip. The strict flag
/// still fails.
async fn with_isolated_database_prepared<T, F, Fut, P, PFut>(body: F, prepare: P) -> Option<T>
where
    F: FnOnce(Control, sqlx::PgPool, String) -> Fut,
    Fut: Future<Output = T>,
    P: FnOnce(String) -> PFut,
    PFut: Future<Output = ()>,
{
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert!(
                std::env::var_os("TURMERIC_REQUIRE_SERVICES").is_none(),
                "TURMERIC_DATABASE_URL must be set when TURMERIC_REQUIRE_SERVICES is set"
            );
            return None;
        }
    };
    let database = format!("turmeric_cache_{}", Uuid::new_v4().simple());
    let admin = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to the TURMERIC_DATABASE_URL server");
    sqlx::query(&format!("CREATE DATABASE \"{database}\""))
        .execute(&admin)
        .await
        .expect("create the isolated database");

    let mut isolated = url::Url::parse(&url).expect("parse TURMERIC_DATABASE_URL");
    isolated.set_path(&format!("/{database}"));
    let setup = AssertUnwindSafe(async {
        prepare(database.clone()).await;
        let control = Control::connect(isolated.as_str())
            .await
            .expect("connect to the isolated database");
        control
            .migrate()
            .await
            .expect("migrate the isolated database");
        control
    })
    .catch_unwind()
    .await;
    let outcome = match setup {
        Ok(control) => {
            AssertUnwindSafe(body(control, admin.clone(), database.clone()))
                .catch_unwind()
                .await
        }
        Err(setup) => Err(setup),
    };
    let cleanup = drop_owned_database(&admin, &database).await;
    match (outcome, cleanup) {
        (Ok(value), Ok(())) => Some(value),
        (Ok(_), Err(cleanup)) => panic!("isolated database cleanup failed: {cleanup}"),
        (Err(payload), Ok(())) => resume_unwind(payload),
        (Err(payload), Err(cleanup)) => {
            eprintln!("isolated database cleanup failed after the test failure: {cleanup}");
            resume_unwind(payload)
        }
    }
}

fn panic_payload(payload: &Box<dyn std::any::Any + Send>) -> String {
    payload
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("non-string panic")
        .to_owned()
}

async fn blocked_lookups(admin: &sqlx::PgPool, database: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity \
         WHERE datname = $1 AND wait_event_type = 'Lock'",
    )
    .bind(database)
    .fetch_one(admin)
    .await
    .unwrap()
}

async fn drop_owned_database(admin: &sqlx::PgPool, database: &str) -> Result<(), sqlx::Error> {
    sqlx::query(&format!("DROP DATABASE \"{database}\" WITH (FORCE)"))
        .execute(admin)
        .await
        .map(|_| ())
}

async fn database_exists(admin: &sqlx::PgPool, database: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM pg_database WHERE datname = $1)")
        .bind(database)
        .fetch_one(admin)
        .await
        .expect("query pg_database")
}

#[tokio::test]
async fn project_keys_origins_and_ttl() {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert!(std::env::var_os("TURMERIC_REQUIRE_SERVICES").is_none());
            return;
        }
    };
    let c = Control::connect(&url).await.unwrap();
    c.migrate().await.unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let actor = Actor::Platform;
    let org = c
        .create_org(&format!("org-{suffix}"), "Test", &actor)
        .await
        .unwrap();
    let mut projects = Vec::new();
    for name in ["a", "b"] {
        projects.push(
            c.create_project(
                NewProject {
                    org_id: org.id,
                    slug: name.into(),
                    name: name.into(),
                    ch_project_id: format!("{name}-{suffix}"),
                    origins: vec![format!("https://{name}.test")],
                    settings: ProjectSettings::default(),
                },
                &actor,
            )
            .await
            .unwrap(),
        );
    }
    let a = &projects[0];
    let nats = async_nats::connect(std::env::var("TURMERIC_NATS_URL").expect("NATS URL"))
        .await
        .unwrap();
    let b = &projects[1];
    let ttl = Duration::from_millis(100);
    // Keep snapshot assertions independent of short TTLs under loaded CI; use
    // a separate short-lived cache to exercise expiry after mutations.
    let metrics = turmeric_telemetry::Metrics::in_memory();
    let (quota, replay_quota) = unlimited_adapters(metrics.clone());
    let state = AppState {
        limits: Arc::new(Limits {
            max_raw_bytes: 4096,
            max_decompressed_bytes: 4096,
            max_events_per_batch: 500,
            max_json_depth: 32,
        }),
        projects: Arc::new(ProjectCache::with_ttl(c.clone(), Duration::from_secs(3600))),
        body_timeout: Duration::from_secs(1),
        jetstream: async_nats::jetstream::new(nats),
        max_raw_bytes: 4096,
        max_payload: 4096,
        metrics,
        objects: None,
        replay: None,
        quota,
        replay_quota,
        legacy_probe: Arc::new(std::sync::Mutex::new(None)),
        batch_gate: Default::default(),
    };
    let app = router(state.clone());
    let expiring_app = router(AppState {
        projects: Arc::new(ProjectCache::with_ttl(c.clone(), ttl)),
        ..state
    });
    let now = chrono::Utc::now().timestamp();
    let mut claims = Claims {
        kid: b.signing_key.kid.clone(),
        project: b.project.ch_project_id.clone(),
        origin: "https://b.test".into(),
        session_id: Uuid::new_v4().to_string(),
        user: None,
        iat: now,
        exp: now + 3600,
    };
    // An authenticated empty batch is accepted without publishing a channel.
    let valid = mint(&claims, &b.signing_key.key_bytes);
    assert_eq!(post(&app, &valid, "https://b.test").await.0, StatusCode::OK);
    assert_eq!(
        post(&expiring_app, &valid, "https://b.test").await.0,
        StatusCode::OK
    );
    let bad_signature = post(&app, &mint(&claims, &[7; 32]), "https://b.test").await;
    assert_eq!(bad_signature.0, StatusCode::UNAUTHORIZED);
    assert_eq!(bad_signature.2, None);
    let malformed_signature = format!("{}.*", valid.rsplit_once('.').unwrap().0);
    for origin in ["https://b.test", "https://foreign.test"] {
        assert_eq!(
            post(&app, &malformed_signature, origin).await,
            bad_signature
        );
    }
    claims.kid = "missing".into();
    assert_eq!(
        post(&app, &mint(&claims, &[7; 32]), "https://b.test").await,
        bad_signature
    );
    claims.project = format!("unknown-{suffix}");
    let unknown = mint(&claims, &[7; 32]);
    assert_eq!(post(&app, &unknown, "https://b.test").await, bad_signature);
    let unknown_malformed = format!("{}.*", unknown.rsplit_once('.').unwrap().0);
    assert_eq!(
        post(&app, &unknown_malformed, "https://b.test").await,
        bad_signature
    );
    claims.project = a.project.ch_project_id.clone();
    claims.kid = b.signing_key.kid.clone();
    assert_eq!(
        post(
            &app,
            &mint(&claims, &b.signing_key.key_bytes),
            "https://b.test"
        )
        .await,
        bad_signature
    );
    claims.project = b.project.ch_project_id.clone();
    claims.origin = "https://a.test".into();
    let isolated = post(
        &app,
        &mint(&claims, &b.signing_key.key_bytes),
        "https://a.test",
    )
    .await;
    assert_eq!(isolated.0, StatusCode::FORBIDDEN);
    assert_eq!(isolated.2, None);
    claims.origin = "https://b.test".into();
    let new = c
        .rotate_signing_key(
            b.project.id,
            None,
            &turmeric_control::Precondition::unconditional(),
            &actor,
        )
        .await
        .unwrap();
    claims.kid = new.kid.clone();
    let rotated = mint(&claims, &new.key_bytes);
    assert_eq!(post(&app, &rotated, "https://b.test").await, bad_signature);
    tokio::time::sleep(ttl + ttl).await;
    assert_eq!(
        post(&expiring_app, &rotated, "https://b.test").await.0,
        StatusCode::OK
    );
    assert_eq!(
        post(&expiring_app, &valid, "https://b.test").await.0,
        StatusCode::OK
    );
    c.revoke_signing_key(
        b.project.id,
        &b.signing_key.kid,
        &turmeric_control::Precondition::unconditional(),
        &actor,
    )
    .await
    .unwrap();
    assert_eq!(post(&app, &valid, "https://b.test").await.0, StatusCode::OK);
    c.patch_project(
        b.project.id,
        ProjectPatch {
            origins: Some(vec!["https://new.test".into()]),
            ..Default::default()
        },
        &turmeric_control::Precondition::unconditional(),
        &actor,
    )
    .await
    .unwrap();
    tokio::time::sleep(ttl + ttl).await;
    assert_eq!(
        post(&expiring_app, &valid, "https://b.test").await,
        bad_signature
    );
    assert_eq!(
        post(&expiring_app, &rotated, "https://b.test").await.0,
        StatusCode::FORBIDDEN
    );
    let cache = ProjectCache::with_ttl(c.clone(), Duration::from_secs(3600));
    let expiring_cache = ProjectCache::with_ttl(c.clone(), ttl);
    let missing = format!("new-{suffix}");
    assert!(cache.resolve(&missing).await.unwrap().is_none());
    assert!(expiring_cache.resolve(&missing).await.unwrap().is_none());
    c.create_project(
        NewProject {
            org_id: org.id,
            slug: "new".into(),
            name: "New".into(),
            ch_project_id: missing.clone(),
            origins: vec!["https://new.test".into()],
            settings: ProjectSettings::default(),
        },
        &actor,
    )
    .await
    .unwrap();
    assert!(cache.resolve(&missing).await.unwrap().is_none());
    tokio::time::sleep(ttl + ttl).await;
    assert!(expiring_cache.resolve(&missing).await.unwrap().is_some());
}

/// Runs against its own database: the exclusive lock on `projects` would stall
/// every other control/ingest test that shares the CI database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cache_hit_is_not_blocked_by_a_slow_miss() {
    let Some(()) = with_isolated_database(|c, admin, database| async move {
        let suffix = Uuid::new_v4().simple().to_string();
        let actor = Actor::Platform;
        let org = c
            .create_org(&format!("org-{suffix}"), "Test", &actor)
            .await
            .unwrap();
        let warm = c
            .create_project(
                NewProject {
                    org_id: org.id,
                    slug: "warm".into(),
                    name: "Warm".into(),
                    ch_project_id: format!("ch-{suffix}"),
                    origins: vec!["https://warm.test".into()],
                    settings: ProjectSettings::default(),
                },
                &actor,
            )
            .await
            .unwrap();
        let cache = Arc::new(ProjectCache::new(c.clone()));
        assert!(
            cache
                .resolve(&warm.project.ch_project_id)
                .await
                .unwrap()
                .is_some()
        );

        // Hold every other `projects` reader behind an exclusive table lock.
        let mut lock = c.pool().acquire().await.unwrap();
        sqlx::query("BEGIN").execute(&mut *lock).await.unwrap();
        sqlx::query("LOCK TABLE projects IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *lock)
            .await
            .unwrap();
        let slow = tokio::spawn({
            let cache = cache.clone();
            async move { cache.resolve("unknown-x").await }
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if blocked_lookups(&admin, &database).await > 0 {
                break;
            }
            assert!(Instant::now() < deadline, "the miss never reached the lock");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let hit = tokio::time::timeout(
            Duration::from_millis(100),
            cache.resolve(&warm.project.ch_project_id),
        )
        .await
        .expect("a cache hit waited behind a slow miss")
        .unwrap();
        assert!(hit.is_some());

        sqlx::query("ROLLBACK").execute(&mut *lock).await.unwrap();
        drop(lock);
        assert!(slow.await.unwrap().unwrap().is_none());
    })
    .await
    else {
        return;
    };
}

/// One project's concurrent misses issue one query, not one per caller.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_misses_for_one_project_share_one_lookup() {
    let Some(()) = with_isolated_database(|c, admin, database| async move {
        let cache = Arc::new(ProjectCache::new(c.clone()));
        let mut lock = c.pool().acquire().await.unwrap();
        sqlx::query("BEGIN").execute(&mut *lock).await.unwrap();
        sqlx::query("LOCK TABLE projects IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *lock)
            .await
            .unwrap();
        let mut lookups = Vec::new();
        for _ in 0..8 {
            let cache = cache.clone();
            lookups.push(tokio::spawn(
                async move { cache.resolve("shared-key").await },
            ));
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if blocked_lookups(&admin, &database).await > 0 {
                break;
            }
            assert!(Instant::now() < deadline, "the miss never reached the lock");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        let blocked = blocked_lookups(&admin, &database).await;
        assert_eq!(
            blocked, 1,
            "concurrent misses for one project left {blocked} queries waiting"
        );
        sqlx::query("ROLLBACK").execute(&mut *lock).await.unwrap();
        drop(lock);
        for lookup in lookups {
            assert!(lookup.await.unwrap().unwrap().is_none());
        }
    })
    .await
    else {
        return;
    };
}

/// Cancelling the request that started a lookup must not start a second one:
/// a bodiless request dropped by its client cannot split the flight.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelling_the_starting_caller_keeps_one_lookup() {
    let Some(()) = with_isolated_database(|c, admin, database| async move {
        let cache = Arc::new(ProjectCache::new(c.clone()));
        let mut lock = c.pool().acquire().await.unwrap();
        sqlx::query("BEGIN").execute(&mut *lock).await.unwrap();
        sqlx::query("LOCK TABLE projects IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *lock)
            .await
            .unwrap();

        let starter = tokio::spawn({
            let cache = cache.clone();
            async move { cache.resolve("cancelled-key").await }
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if blocked_lookups(&admin, &database).await > 0 {
                break;
            }
            assert!(Instant::now() < deadline, "the miss never reached the lock");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let waiter = tokio::spawn({
            let cache = cache.clone();
            async move { cache.resolve("cancelled-key").await }
        });
        tokio::time::sleep(Duration::from_millis(50)).await;

        // The client that started the lookup disconnects. Its waiter, and a third
        // caller arriving after the cancellation, must join the same lookup.
        starter.abort();
        let late = tokio::spawn({
            let cache = cache.clone();
            async move { cache.resolve("cancelled-key").await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let blocked = blocked_lookups(&admin, &database).await;
        assert_eq!(
            blocked, 1,
            "a cancelled starter left {blocked} lookups for one project"
        );

        sqlx::query("ROLLBACK").execute(&mut *lock).await.unwrap();
        drop(lock);
        assert!(waiter.await.unwrap().unwrap().is_none());
        assert!(late.await.unwrap().unwrap().is_none());
    })
    .await
    else {
        return;
    };
}

/// A cold resolve reads the project id, origins and key ring only, so it must
/// not wait on `project_settings`. The timezone snapshot it used to copy made
/// an unrelated locked settings row block every cold authentication in the
/// database.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cold_resolution_does_not_wait_for_project_settings() {
    let Some(()) = with_isolated_database(|c, admin, database| async move {
        let suffix = Uuid::new_v4().simple().to_string();
        let actor = Actor::Platform;
        let org = c
            .create_org(&format!("org-{suffix}"), "Test", &actor)
            .await
            .unwrap();
        let created = c
            .create_project(
                NewProject {
                    org_id: org.id,
                    slug: "locked".into(),
                    name: "Locked".into(),
                    ch_project_id: format!("locked-{suffix}"),
                    origins: vec![
                        "https://zeta.example.test".into(),
                        "https://alpha.example.test".into(),
                    ],
                    settings: ProjectSettings::default(),
                },
                &actor,
            )
            .await
            .unwrap();
        let rotated = c
            .rotate_signing_key(
                created.project.id,
                None,
                &turmeric_control::Precondition::unconditional(),
                &actor,
            )
            .await
            .unwrap();

        let mut lock = c.pool().acquire().await.unwrap();
        sqlx::query("BEGIN").execute(&mut *lock).await.unwrap();
        sqlx::query("LOCK TABLE project_settings IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *lock)
            .await
            .unwrap();

        let cache = Arc::new(ProjectCache::new(c.clone()));
        let ch_project_id = created.project.ch_project_id.clone();
        // A watchdog for a wedged lookup only. The held lock is the ordering
        // proof; this is not a latency budget.
        let resolved = tokio::time::timeout(Duration::from_secs(10), {
            let cache = cache.clone();
            let project = ch_project_id.clone();
            async move { cache.resolve(&project).await }
        })
        .await;

        // The lock is still held: a settings read for the same project cannot
        // proceed until the rollback below.
        let probe = tokio::spawn({
            let c = c.clone();
            let id = created.project.id;
            async move { c.settings(id).await }
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if blocked_lookups(&admin, &database).await > 0 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the probe never reached the lock"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        sqlx::query("ROLLBACK").execute(&mut *lock).await.unwrap();
        drop(lock);
        // The rollback released every blocked statement, including any lookup
        // the watchdog gave up on; settle it before the fixture cleanup.
        probe.await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(10), {
            let cache = cache.clone();
            let project = ch_project_id.clone();
            async move { cache.resolve(&project).await }
        })
        .await
        .expect("the lookup settles once the lock is released")
        .unwrap()
        .expect("the project exists");

        let verification = resolved
            .expect("a cold resolve waited for the project_settings lock")
            .unwrap()
            .expect("the project exists");
        assert_eq!(verification.id, created.project.id);
        assert_eq!(
            verification.origins,
            vec![
                "https://alpha.example.test".to_string(),
                "https://zeta.example.test".to_string(),
            ]
        );
        assert_eq!(
            verification.keys.get(&created.signing_key.kid),
            Some(&created.signing_key.key_bytes)
        );
        assert_eq!(
            verification.keys.get(&rotated.kid),
            Some(&rotated.key_bytes)
        );
        assert_eq!(verification.keys.len(), 2);
    })
    .await
    else {
        return;
    };
}

/// Connects to the server named by `TURMERIC_DATABASE_URL` without creating a
/// database. Missing configuration keeps the suite's skip-or-fail rule.
async fn admin_pool() -> Option<sqlx::PgPool> {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert!(
                std::env::var_os("TURMERIC_REQUIRE_SERVICES").is_none(),
                "TURMERIC_DATABASE_URL must be set when TURMERIC_REQUIRE_SERVICES is set"
            );
            return None;
        }
    };
    Some(
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&url)
            .await
            .expect("connect to the TURMERIC_DATABASE_URL server"),
    )
}

fn database_name(payload: &str) -> String {
    let marker = "database \"";
    let start = payload
        .find(marker)
        .expect("failure names the generated database")
        + marker.len();
    let end = payload[start..].find('"').expect("database name is quoted");
    payload[start..start + end].to_owned()
}

/// Outside the fixture, a setup panic and a test-body panic must both leave
/// their generated database gone. The query is `pg_database` on the admin
/// connection, and only that exact name is checked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn isolated_database_is_dropped_after_setup_and_body_failures() {
    let Some(admin) = admin_pool().await else {
        return;
    };

    let setup = AssertUnwindSafe(async {
        with_isolated_database_prepared(
            |_control, _admin, _database| async move {},
            |database| async move {
                panic!("setup failed after creating database \"{database}\"");
            },
        )
        .await;
    })
    .catch_unwind()
    .await
    .expect_err("setup panic must escape the fixture");
    let setup_message = panic_payload(&setup);
    assert!(
        setup_message.contains("setup failed after creating database"),
        "cleanup replaced the setup failure: {setup_message}"
    );
    let setup_database = database_name(&setup_message);
    assert!(
        !database_exists(&admin, &setup_database).await,
        "{setup_database} survived a setup failure"
    );

    let body = AssertUnwindSafe(async {
        with_isolated_database(|_control, _admin, database| async move {
            panic!("body failed while using database \"{database}\"");
        })
        .await;
    })
    .catch_unwind()
    .await
    .expect_err("body panic must escape the fixture");
    let body_message = panic_payload(&body);
    assert!(
        body_message.contains("body failed while using database"),
        "cleanup replaced the body failure: {body_message}"
    );
    let body_database = database_name(&body_message);
    assert_ne!(setup_database, body_database);
    assert!(
        !database_exists(&admin, &body_database).await,
        "{body_database} survived a test-body panic"
    );
}

/// Successful completion drops the same generated database, and nothing else.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn isolated_database_is_dropped_after_success() {
    let Some(admin) = admin_pool().await else {
        return;
    };
    let Some(database) = with_isolated_database(|_control, _admin, database| async move {
        assert!(database.starts_with("turmeric_cache_"));
        database
    })
    .await
    else {
        return;
    };
    assert!(
        !database_exists(&admin, &database).await,
        "{database} survived successful completion"
    );
}
