//! Two API processes run [`detect`] for the same hour. Every process runs the
//! detector, so the second pass must not rewrite what the first one stored.
//!
//! Needs real Postgres and ClickHouse. Skips unless both service URLs are set.
//! `TURMERIC_REQUIRE_SERVICES=1` turns a missing URL into a failure.

use super::detect;
use crate::AppState;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use sqlx::{Connection as _, PgConnection};
use std::time::Duration;
use turmeric_control::{Actor, Control, NewProject, Project, ProjectSettings};
use uuid::Uuid;

/// Advisory lock key that holds the first pass before its commit.
const HOLD: i64 = 174;

struct World {
    state: AppState,
    /// Watches and holds the passes from outside their pool.
    db: PgConnection,
    project_id: Uuid,
    ch_project_id: String,
    /// Start of the current UTC hour, in seconds: the window `detect` reports.
    window: i64,
}

fn service(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(url) => Some(url),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("{name} must be set")
        }
        Err(_) => None,
    }
}

/// A project whose last full hour is an error spike over three clean hours.
async fn world() -> Option<World> {
    let pg = service("TURMERIC_DATABASE_URL")?;
    let ch = service("TURMERIC_CLICKHOUSE_URL")?;
    let name = format!("tdet_{}", Uuid::new_v4().simple());
    let mut admin_pg = PgConnection::connect(&pg).await.expect("postgres");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin_pg)
        .await
        .expect("create database");
    let mut url = url::Url::parse(&pg).expect("database url");
    url.set_path(&name);
    let control = Control::connect(url.as_str()).await.expect("control");
    control.migrate().await.expect("migrate");
    let suffix = Uuid::new_v4().simple().to_string();
    let ch_project_id = format!("dt{suffix}")[..16].to_string();
    let org = control
        .create_org(&format!("org-{suffix}"), "Detector", &Actor::Platform)
        .await
        .expect("org");
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: format!("p-{suffix}"),
                name: "Detector".into(),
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
    let manifest = turmeric_chaccess::ReaderManifest::parse(
        json!({"version": 2, "projects": {ch_project_id.clone(): {"password": credentials.password}}, "restricted": {}})
            .to_string()
            .as_bytes(),
    )
    .expect("manifest");

    // A second update in a later hour would be legitimate, so both passes must
    // run in one hour.
    let left = 3600 - Utc::now().timestamp() % 3600;
    if left < 60 {
        tokio::time::sleep(Duration::from_secs(left as u64 + 1)).await;
    }
    let world = World {
        state: AppState {
            control,
            sdk: None,
            clickhouse: admin,
            readers: Some(turmeric_chaccess::ReaderFactory::new(&ch, manifest)),
            metrics: turmeric_telemetry::Metrics::in_memory(),
            objects: None,
            kek_lookup: None,
            nats: None,
            erasure_start: 0,
            erasure_end: 24 * 60,
            query_cache: crate::query_cache::Cache::new(),
            jwt_verifier: None,
            agent_runtime: None,
        },
        db: PgConnection::connect(url.as_str()).await.expect("watcher"),
        project_id: created.project.id,
        ch_project_id,
        window: Utc::now().timestamp() / 3600 * 3600,
    };
    for hours_ago in 2..5 {
        for n in 0..10 {
            event(
                &world,
                "view",
                &format!("clean-{hours_ago}-{n}"),
                hours_ago,
                0,
            )
            .await;
        }
    }
    for n in 0..5 {
        event(&world, "$exception", &format!("failed-{n}"), 1, n).await;
    }
    Some(world)
}

/// One event `second` seconds into the hour that began `hours_ago` hours before
/// the window.
async fn event(world: &World, name: &str, session: &str, hours_ago: i64, second: i64) {
    world
        .state
        .clickhouse
        .query(
            "INSERT INTO turmeric.events (project_id, uuid, event, distinct_id, session_id, ts, properties, release, expire_at) \
             VALUES (?, generateUUIDv4(), ?, 'person', ?, fromUnixTimestamp64Milli(?), '{}', 'v1', toDateTime('2099-01-01 00:00:00'))",
        )
        .bind(&world.ch_project_id)
        .bind(name)
        .bind(session)
        .bind((world.window - hours_ago * 3600 + second) * 1000)
        .execute()
        .await
        .expect("event");
}

struct Finding {
    status: String,
    impact: Value,
    session_id: Option<String>,
    updated_at: DateTime<Utc>,
}

/// Runs a second pass while the first is stopped with its finding and hour
/// record written but not committed. Returns the stored finding and the time the
/// first pass's transaction began.
async fn overlap(world: &mut World) -> (Finding, DateTime<Utc>) {
    sqlx::raw_sql(&format!(
        "CREATE FUNCTION hold_pass() RETURNS trigger LANGUAGE plpgsql AS
           $$ BEGIN PERFORM pg_advisory_xact_lock({HOLD}); RETURN NEW; END $$;
         CREATE TRIGGER hold_pass AFTER INSERT ON finding_occurrences
           FOR EACH ROW EXECUTE FUNCTION hold_pass();
         SELECT pg_advisory_lock({HOLD});"
    ))
    .execute(&mut world.db)
    .await
    .expect("hold");

    let state = world.state.clone();
    let mut first = tokio::spawn(async move { detect(&state).await });
    let started = blocked(&mut world.db, "%finding_occurrences%", &mut first).await;

    // A newer failed session: a second update would move the finding to it.
    event(world, "$exception", "later", 1, 60).await;
    let state = world.state.clone();
    let mut second = tokio::spawn(async move { detect(&state).await });
    blocked(&mut world.db, "INSERT INTO detectors%", &mut second).await;

    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(HOLD)
        .execute(&mut world.db)
        .await
        .expect("release");
    first.await.expect("join").expect("first pass");
    second.await.expect("join").expect("second pass");

    let findings = sqlx::query_as::<_, (String, Value, Option<String>, DateTime<Utc>)>(
        "SELECT status,impact,session_id,updated_at FROM findings WHERE project_id=$1",
    )
    .bind(world.project_id)
    .fetch_all(&mut world.db)
    .await
    .expect("findings");
    let hours: Vec<i64> = sqlx::query_scalar(
        "SELECT extract(epoch FROM o.window_end)::bigint FROM finding_occurrences o \
         JOIN findings f ON f.id=o.finding_id WHERE f.project_id=$1",
    )
    .bind(world.project_id)
    .fetch_all(&mut world.db)
    .await
    .expect("hour records");
    assert_eq!(hours, [world.window]);
    assert_eq!(findings.len(), 1, "one finding");
    let (status, impact, session_id, updated_at) = findings.into_iter().next().unwrap();
    let finding = Finding {
        status,
        impact,
        session_id,
        updated_at,
    };
    (finding, started)
}

/// Waits until a statement like `statement` waits for a lock, and returns when
/// its transaction began.
async fn blocked(
    db: &mut PgConnection,
    statement: &str,
    pass: &mut tokio::task::JoinHandle<anyhow::Result<()>>,
) -> DateTime<Utc> {
    for _ in 0..600 {
        let waiting = sqlx::query_scalar(
            "SELECT xact_start FROM pg_stat_activity \
             WHERE datname=current_database() AND wait_event_type='Lock' AND query LIKE $1",
        )
        .bind(statement)
        .fetch_optional(&mut *db)
        .await
        .expect("activity");
        if let Some(started) = waiting {
            return started;
        }
        if pass.is_finished() {
            panic!("the pass ended before it waited: {:?}", pass.await);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("no statement like {statement} waited for a lock");
}

fn assert_first_pass_kept(finding: &Finding, status: &str, started: DateTime<Utc>) {
    assert_eq!(finding.status, status);
    assert_eq!(finding.updated_at, started);
    assert_eq!(finding.session_id.as_deref(), Some("failed-4"));
    assert_eq!(finding.impact["affected"], 5);
    assert_eq!(finding.impact["exposed"], 5);
}

#[tokio::test]
async fn overlapping_passes_store_a_first_finding_once() {
    let Some(mut world) = world().await else {
        return;
    };
    let (finding, started) = overlap(&mut world).await;
    assert_first_pass_kept(&finding, "detected", started);
}

#[tokio::test]
async fn overlapping_passes_reopen_a_finding_once() {
    let Some(mut world) = world().await else {
        return;
    };
    sqlx::query(
        "INSERT INTO findings(id,project_id,category,status,impact,release,session_id,updated_at) \
         VALUES($1,$2,'error_spike','resolved',$3,'v1','old',now()-interval '1 day')",
    )
    .bind(Uuid::new_v4())
    .bind(world.project_id)
    .bind(json!({"window_end": world.window - 86400, "at_ms": 0}))
    .execute(&mut world.db)
    .await
    .expect("resolved finding");
    let (finding, started) = overlap(&mut world).await;
    assert_first_pass_kept(&finding, "reopened", started);
}
