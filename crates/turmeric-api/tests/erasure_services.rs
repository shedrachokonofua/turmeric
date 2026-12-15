//! Person erasure against real Postgres, ClickHouse and object storage.
//!
//! One person has an anonymous id and an identified id, plus a replay, in
//! project A. Project B stores the same distinct id and is not touched. The
//! request shreds the replay immediately, then, once its shortened window has
//! opened, removes that person's events, network, errors and vitals in A,
//! expires the identity mappings, records counts, and writes the audit row.
//! Dropping the runner mid-job and starting another resumes the same request.
//! A successful query job that already holds a count is no longer readable
//! after the event phase.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use chrono::Utc;
use serde_json::json;
use tower::ServiceExt;
use turmeric_api::{AppState, router};
use turmeric_control::{
    Actor, AuditFilter, Control, NewApiToken, NewProject, ProjectSettings, Role, Scope,
};
use turmeric_objects::replay::{self, chunk_key};
use turmeric_objects::{Storage, StorageConfig};
use turmeric_protocol::replay::SessionKey;
use turmeric_protocol::replay_crypto::{DEK_LEN, Kek};
use uuid::Uuid;

fn required(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("{name} must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => None,
    }
}

fn storage_from_env(endpoint: String) -> Storage {
    Storage::new(&StorageConfig {
        endpoint,
        bucket: std::env::var("TURMERIC_S3_BUCKET").unwrap_or_else(|_| "turmeric-ci".into()),
        region: std::env::var("TURMERIC_S3_REGION").unwrap_or_else(|_| "us-east-1".into()),
        path_style: true,
        access_key_id: std::env::var("TURMERIC_S3_ACCESS_KEY_ID")
            .unwrap_or_else(|_| "minio".into()),
        secret_access_key: std::env::var("TURMERIC_S3_SECRET_ACCESS_KEY")
            .unwrap_or_else(|_| "minio-secret".into()),
    })
    .expect("object storage client")
}

const KEK_KEY: [u8; DEK_LEN] = [9u8; DEK_LEN];

struct Tenant {
    ch: String,
    project: Uuid,
    token: String,
}

async fn tenant(control: &Control, slug: &str) -> Tenant {
    let ch = format!("e{}", &Uuid::new_v4().simple().to_string()[..8]);
    let org = control
        .create_org(&format!("org-{slug}-{ch}"), "Erasure", &Actor::Platform)
        .await
        .unwrap();
    let project = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: slug.into(),
                name: slug.into(),
                ch_project_id: ch.clone(),
                origins: vec!["https://erasure.example".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let token = control
        .create_api_token(
            NewApiToken {
                org: org.id,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: Some(project.project.id),
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    Tenant {
        ch,
        project: project.project.id,
        token: token.plaintext,
    }
}

fn app(control: Control, clickhouse: clickhouse::Client, objects: Storage) -> axum::Router {
    router(AppState {
        control,
        sdk: None,
        clickhouse,
        readers: None,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: Some(objects),
        kek_lookup: Some(Arc::new(|kid: &str| (kid == "rk1").then_some(KEK_KEY))
            as turmeric_protocol::replay::KekLookup),
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    })
}

async fn send(
    app: &axum::Router,
    token: &str,
    method: &str,
    path: &str,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    let request = if let Some(body) = body {
        request
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    } else {
        request.body(Body::empty()).unwrap()
    };
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    let json = if bytes.is_empty() {
        serde_json::Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(json!({"raw": String::from_utf8_lossy(&bytes)}))
    };
    (status, json)
}

async fn count(ch: &clickhouse::Client, table: &str, project: &str, distinct_id: &str) -> u64 {
    ch.query(&format!(
        "SELECT count() AS n FROM {table} WHERE project_id = ? AND distinct_id = ?"
    ))
    .bind(project)
    .bind(distinct_id)
    .fetch_one::<Count>()
    .await
    .unwrap()
    .n
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct Count {
    n: u64,
}

async fn insert_event(ch: &clickhouse::Client, project: &str, distinct_id: &str, session: &str) {
    let now = Utc::now().format("%Y-%m-%d %H:%M:%S%.3f").to_string();
    let expire = (Utc::now() + chrono::TimeDelta::days(30))
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    ch.query(
        "INSERT INTO turmeric.events \
         (project_id, uuid, event, distinct_id, session_id, ts, client_ts, sent_at, received_at, \
          properties, person_properties, release, trace_id, span_id, batch_id, expire_at) \
         VALUES (?, ?, 'page_view', ?, ?, ?, ?, ?, ?, '{}', '{}', '', '', '', 'b', ?)",
    )
    .bind(project)
    .bind(Uuid::new_v4())
    .bind(distinct_id)
    .bind(session)
    .bind(&now)
    .bind(&now)
    .bind(&now)
    .bind(&now)
    .bind(&expire)
    .execute()
    .await
    .unwrap();
}

#[derive(clickhouse::Row, serde::Serialize)]
struct NetworkInsert {
    project_id: String,
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
    session_id: String,
    distinct_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    ts: chrono::DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    client_ts: chrono::DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: chrono::DateTime<Utc>,
    method: String,
    url: String,
    host: String,
    path: String,
    status: Option<u16>,
    initiator: String,
    start: f64,
    duration: f64,
    timing: String,
    request_headers: Vec<(String, String)>,
    response_headers: Vec<(String, String)>,
    request_body: String,
    response_body: String,
    trace_id: String,
    span_id: String,
    error: String,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: chrono::DateTime<Utc>,
}

#[derive(clickhouse::Row, serde::Serialize)]
struct ErrorInsert {
    project_id: String,
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
    session_id: String,
    distinct_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    ts: chrono::DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    client_ts: chrono::DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: chrono::DateTime<Utc>,
    kind: String,
    level: String,
    #[serde(rename = "type")]
    error_type: String,
    message: String,
    raw_stack: String,
    symbolicated_stack: String,
    fingerprint: String,
    args: String,
    release: String,
    url: String,
    trace_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: chrono::DateTime<Utc>,
}

#[derive(clickhouse::Row, serde::Serialize)]
struct VitalInsert {
    project_id: String,
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
    session_id: String,
    distinct_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    ts: chrono::DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    client_ts: chrono::DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: chrono::DateTime<Utc>,
    name: String,
    value: f64,
    rating: String,
    navigation_type: String,
    attribution: String,
    loaf_scripts: String,
    profile_ref: String,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: chrono::DateTime<Utc>,
}

async fn insert_network(ch: &clickhouse::Client, row: &NetworkInsert) {
    let mut insert = ch
        .insert_unescaped::<NetworkInsert>("turmeric.network")
        .await
        .unwrap();
    insert.write(row).await.unwrap();
    insert.end().await.unwrap();
}

async fn insert_error(ch: &clickhouse::Client, row: &ErrorInsert) {
    let mut insert = ch
        .insert_unescaped::<ErrorInsert>("turmeric.errors")
        .await
        .unwrap();
    insert.write(row).await.unwrap();
    insert.end().await.unwrap();
}

async fn insert_vital(ch: &clickhouse::Client, row: &VitalInsert) {
    let mut insert = ch
        .insert_unescaped::<VitalInsert>("turmeric.vitals")
        .await
        .unwrap();
    insert.write(row).await.unwrap();
    insert.end().await.unwrap();
}

async fn map_identity(ch: &clickhouse::Client, project: &str, distinct_id: &str, person: &str) {
    let expire = (Utc::now() + chrono::TimeDelta::days(30))
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    ch.query(
        "INSERT INTO turmeric.person_distinct_id \
         (project_id, distinct_id, person_id, version, expire_at) VALUES (?, ?, ?, 1, ?)",
    )
    .bind(project)
    .bind(distinct_id)
    .bind(person)
    .bind(&expire)
    .execute()
    .await
    .unwrap();
}

#[derive(clickhouse::Row, serde::Deserialize)]
struct Live {
    n: u64,
}

async fn live_mappings(ch: &clickhouse::Client, project: &str, person: &str) -> u64 {
    ch.query(
        "SELECT count() AS n FROM turmeric.person_distinct_id FINAL \
         WHERE project_id = ? AND person_id = ? AND expire_at > now()",
    )
    .bind(project)
    .bind(person)
    .fetch_one::<Live>()
    .await
    .unwrap()
    .n
}

/// One session row exists when any of its states does. `sessions` is an
/// AggregatingMergeTree fed by five materialized views, so `count()` is the
/// number of contributing inserts, not sessions.
async fn session_rows(ch: &clickhouse::Client, project: &str, session: &str) -> u64 {
    ch.query(
        "SELECT uniqExact(session_id) AS n FROM turmeric.sessions \
         WHERE project_id = ? AND session_id = ?",
    )
    .bind(project)
    .bind(session)
    .fetch_one::<Live>()
    .await
    .unwrap()
    .n
}

async fn insert_replay_index(
    ch: &clickhouse::Client,
    project: &str,
    session: &str,
    distinct_id: &str,
) {
    let now = Utc::now().format("%Y-%m-%d %H:%M:%S%.3f").to_string();
    let expire = (Utc::now() + chrono::TimeDelta::days(30))
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();
    ch.query(
        "INSERT INTO turmeric.replay_index \
         (project_id, session_id, distinct_id, seq, object_key, first_ts, last_ts, bytes, raw_bytes, \
          asset_refs, key_ref, received_at, expire_at) \
         VALUES (?, ?, ?, 0, 'replay/object', ?, ?, 1, 1, [], 'replay/key', ?, ?)",
    )
    .bind(project)
    .bind(session)
    .bind(distinct_id)
    .bind(&now)
    .bind(&now)
    .bind(&now)
    .bind(&expire)
    .execute()
    .await
    .unwrap();
}

async fn replay_rows(ch: &clickhouse::Client, project: &str, session: &str) -> u64 {
    ch.query(
        "SELECT count() AS n FROM turmeric.replay_index \
         WHERE project_id = ? AND session_id = ?",
    )
    .bind(project)
    .bind(session)
    .fetch_one::<Live>()
    .await
    .unwrap()
    .n
}

#[tokio::test]
async fn erasure_removes_one_project_and_resumes() {
    let (Some(database), Some(clickhouse_url), Some(endpoint)) = (
        required("TURMERIC_DATABASE_URL"),
        required("TURMERIC_CLICKHOUSE_URL"),
        required("TURMERIC_S3_ENDPOINT"),
    ) else {
        eprintln!("skipping: erasure services are not configured");
        return;
    };
    let control = Control::connect(&database).await.unwrap();
    control.migrate().await.unwrap();
    let ch = turmeric_store::client(&clickhouse_url, "default", "");
    turmeric_store::migrate(&ch, &control).await.unwrap();
    let storage = storage_from_env(endpoint);
    storage.verify_bucket().await.unwrap();

    let a = tenant(&control, "a").await;
    let b = tenant(&control, "b").await;
    let person = "person-1";
    let anon = "anon-1";
    let session = format!("sess-{}", Uuid::new_v4().simple());

    for (project, id) in [(&a.ch, anon), (&a.ch, person), (&b.ch, anon)] {
        insert_event(&ch, project, id, &session).await;
    }
    // One event, one session, one distinct id. Binding the project id into
    // the distinct-id slot does not find this session, so its key would stay.
    let lone = format!("lone-{}", Uuid::new_v4().simple());
    insert_event(&ch, &a.ch, person, &lone).await;
    let now = Utc::now();
    let expire = now + chrono::TimeDelta::days(30);
    insert_network(
        &ch,
        &NetworkInsert {
            project_id: a.ch.clone(),
            uuid: Uuid::new_v4(),
            session_id: session.clone(),
            distinct_id: person.into(),
            ts: now,
            client_ts: now,
            received_at: now,
            method: "GET".into(),
            url: "https://example.test/".into(),
            host: "example.test".into(),
            path: "/".into(),
            status: Some(200),
            initiator: "fetch".into(),
            start: 0.0,
            duration: 1.0,
            timing: "{}".into(),
            request_headers: Vec::new(),
            response_headers: Vec::new(),
            request_body: String::new(),
            response_body: String::new(),
            trace_id: String::new(),
            span_id: String::new(),
            error: String::new(),
            expire_at: expire,
        },
    )
    .await;
    insert_error(
        &ch,
        &ErrorInsert {
            project_id: a.ch.clone(),
            uuid: Uuid::new_v4(),
            session_id: session.clone(),
            distinct_id: person.into(),
            ts: now,
            client_ts: now,
            received_at: now,
            kind: "js".into(),
            level: "error".into(),
            error_type: "Error".into(),
            message: "boom".into(),
            raw_stack: String::new(),
            symbolicated_stack: String::new(),
            fingerprint: "fp".into(),
            args: String::new(),
            release: String::new(),
            url: String::new(),
            trace_id: String::new(),
            expire_at: expire,
        },
    )
    .await;
    insert_vital(
        &ch,
        &VitalInsert {
            project_id: a.ch.clone(),
            uuid: Uuid::new_v4(),
            session_id: session.clone(),
            distinct_id: person.into(),
            ts: now,
            client_ts: now,
            received_at: now,
            name: "lcp".into(),
            value: 1.5,
            rating: "good".into(),
            navigation_type: "navigate".into(),
            attribution: "{}".into(),
            loaf_scripts: String::new(),
            profile_ref: String::new(),
            expire_at: expire,
        },
    )
    .await;
    map_identity(&ch, &a.ch, anon, person).await;
    map_identity(&ch, &a.ch, person, person).await;
    map_identity(&ch, &b.ch, anon, person).await;
    assert_eq!(
        session_rows(&ch, &a.ch, &session).await,
        1,
        "fixture session"
    );
    assert_eq!(
        session_rows(&ch, &b.ch, &session).await,
        1,
        "project B session"
    );
    // The replay index stores the token user in plaintext. One row per
    // project, so the deletion must remove A's and leave B's.
    insert_replay_index(&ch, &a.ch, &session, person).await;
    insert_replay_index(&ch, &b.ch, &session, anon).await;
    assert_eq!(replay_rows(&ch, &a.ch, &session).await, 1);
    assert_eq!(replay_rows(&ch, &b.ch, &session).await, 1);

    let active = Kek {
        kid: "rk1".into(),
        key: KEK_KEY,
    };
    let lookup: turmeric_protocol::replay::KekLookup =
        Arc::new(|kid: &str| (kid == "rk1").then_some(KEK_KEY));
    let opened = replay::open_session(&storage, &a.ch, &session, &active, &lookup)
        .await
        .unwrap();
    let SessionKey::Open { dek, .. } = opened else {
        panic!("session did not open");
    };
    let key = chunk_key(&a.ch, &session, 0, "chunk").unwrap();
    let sealed = turmeric_protocol::replay::seal_chunk(&dek, &key, b"tape").unwrap();
    storage
        .put(&key, bytes::Bytes::from(sealed), None)
        .await
        .unwrap();
    let plaintext = replay::load_chunk(&storage, &a.ch, &session, "00000000-chunk", &lookup)
        .await
        .unwrap();
    assert_eq!(plaintext.as_deref(), Some(&b"tape"[..]));
    let lone_open = replay::open_session(&storage, &a.ch, &lone, &active, &lookup)
        .await
        .unwrap();
    let SessionKey::Open { dek: lone_dek, .. } = lone_open else {
        panic!("lone session did not open");
    };
    let lone_key = chunk_key(&a.ch, &lone, 0, "chunk").unwrap();
    let lone_sealed = turmeric_protocol::replay::seal_chunk(&lone_dek, &lone_key, b"lone").unwrap();
    storage
        .put(&lone_key, bytes::Bytes::from(lone_sealed), None)
        .await
        .unwrap();

    // A succeeded query job whose result names the person. Erasure must make
    // this result unreadable.
    let job_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO query_jobs \
         (id, project_id, principal, insight, spec_hash, state, result, finished_at) \
         VALUES ($1, $2, 'platform:bootstrap', '{\"kind\":\"trends\"}'::jsonb, \
                 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', \
                 'succeeded', '{\"persons\":1}'::jsonb, now())",
    )
    .bind(job_id)
    .bind(a.project)
    .execute(control.pool())
    .await
    .unwrap();

    let app = app(control.clone(), ch.clone(), storage.clone());
    let (status, created) = send(
        &app,
        &a.token,
        "POST",
        &format!("/api/v1/projects/{}/erasures", a.project),
        Some(json!({
            "person_id": person,
            "delete_after": "2099-01-01T00:00:00Z"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{created}");
    let id = created["id"].as_str().unwrap().to_owned();
    let (status, again) = send(
        &app,
        &a.token,
        "POST",
        &format!("/api/v1/projects/{}/erasures", a.project),
        Some(json!({
            "person_id": person,
            "delete_after": "2099-01-01T00:00:00Z"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["id"], created["id"]);

    // Replay keys die on the first lease, before the window. Stop once the
    // phase has moved to events so the restart below resumes the deletes.
    let runner = turmeric_api::erasure_runner(
        control.clone(),
        ch.clone(),
        Some(storage.clone()),
        format!("erasure-{id}"),
    );
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn(async move {
        runner
            .run(async move {
                let _ = stop_rx.clone().changed().await;
            })
            .await;
    });
    let mut saw_events = false;
    let mut last = serde_json::Value::Null;
    for _ in 0..50 {
        let (status, body) = send(
            &app,
            &a.token,
            "GET",
            &format!("/api/v1/projects/{}/erasures/{id}", a.project),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        last = body;
        if last["phase"] == "events" || last["state"] == "done" || last["state"] == "failed" {
            saw_events = last["state"] != "failed";
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(saw_events, "replay phase did not finish: {last}");
    let loaded = replay::load_chunk(&storage, &a.ch, &session, "00000000-chunk", &lookup).await;
    assert!(
        matches!(
            loaded,
            Err(turmeric_objects::replay::ReplayError::Crypto(_))
        ),
        "replay still readable: {loaded:?}"
    );
    let lone_loaded = replay::load_chunk(&storage, &a.ch, &lone, "00000000-chunk", &lookup).await;
    assert!(
        matches!(
            lone_loaded,
            Err(turmeric_objects::replay::ReplayError::Crypto(_))
        ),
        "lone replay still readable: {lone_loaded:?}"
    );
    let _ = stop_tx.send(true);
    let _ = handle.await;

    // The far window has not opened, so rows remain. Bring the window to now
    // and start a second runner: that is the restart.
    sqlx::query("UPDATE erasures SET delete_after = now() - interval '1 second' WHERE id = $1")
        .bind(Uuid::parse_str(&id).unwrap())
        .execute(control.pool())
        .await
        .unwrap();
    let reached = Arc::new(tokio::sync::Barrier::new(2));
    let proceed = Arc::new(tokio::sync::Barrier::new(2));
    let runner = turmeric_api::erasure_runner(
        control.clone(),
        ch.clone(),
        Some(storage.clone()),
        format!("erasure-resume-{id}"),
    )
    .with_finalize_gate(turmeric_api::erasure::FinalizeGate {
        reached: reached.clone(),
        proceed: proceed.clone(),
    });
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn(async move {
        runner
            .run(async move {
                let _ = stop_rx.clone().changed().await;
            })
            .await;
    });

    // The blocker: an `$identify` links a new anonymous id with pre-existing
    // events and a replay after the initial resolution and row deletes. The
    // finalization recheck must erase that data and the new replay key before
    // it removes the mapping.
    reached.wait().await;
    let late = format!("late-{}", Uuid::new_v4().simple());
    let late_session = format!("sess-{}", Uuid::new_v4().simple());
    insert_event(&ch, &a.ch, &late, &late_session).await;
    map_identity(&ch, &a.ch, &late, person).await;
    let late_open = replay::open_session(&storage, &a.ch, &late_session, &active, &lookup)
        .await
        .unwrap();
    let SessionKey::Open { dek: late_dek, .. } = late_open else {
        panic!("late session did not open");
    };
    let late_key = chunk_key(&a.ch, &late_session, 0, "chunk").unwrap();
    let late_sealed = turmeric_protocol::replay::seal_chunk(&late_dek, &late_key, b"late").unwrap();
    storage
        .put(&late_key, bytes::Bytes::from(late_sealed), None)
        .await
        .unwrap();
    assert!(
        replay::load_chunk(&storage, &a.ch, &late_session, "00000000-chunk", &lookup)
            .await
            .unwrap()
            .is_some()
    );
    proceed.wait().await;
    let mut done = None;
    for _ in 0..80 {
        let (_, body) = send(
            &app,
            &a.token,
            "GET",
            &format!("/api/v1/projects/{}/erasures/{id}", a.project),
            None,
        )
        .await;
        if body["state"] == "done" || body["state"] == "failed" {
            done = Some(body);
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let _ = stop_tx.send(true);
    let _ = handle.await;
    let done = done.expect("erasure did not finish");
    assert_eq!(done["state"], "done", "{done}");
    assert!(done["counts"]["events"].as_u64().unwrap() >= 2, "{done}");
    assert!(done["counts"]["network"].as_u64().unwrap() >= 1, "{done}");
    assert!(done["counts"]["errors"].as_u64().unwrap() >= 1, "{done}");
    assert!(done["counts"]["vitals"].as_u64().unwrap() >= 1, "{done}");
    assert!(
        done["counts"]["replay_keys"].as_u64().unwrap() >= 1,
        "{done}"
    );
    assert!(done["counts"]["identity"].as_u64().unwrap() >= 1, "{done}");
    assert!(
        done["counts"]["query_results"].as_u64().unwrap() >= 1,
        "{done}"
    );

    for id in [anon, person] {
        assert_eq!(count(&ch, "turmeric.events", &a.ch, id).await, 0, "{id}");
    }
    assert_eq!(count(&ch, "turmeric.network", &a.ch, person).await, 0);
    assert_eq!(count(&ch, "turmeric.errors", &a.ch, person).await, 0);
    assert_eq!(count(&ch, "turmeric.vitals", &a.ch, person).await, 0);
    assert_eq!(live_mappings(&ch, &a.ch, person).await, 0);
    assert_eq!(session_rows(&ch, &a.ch, &session).await, 0);
    // The id linked after the first delete lost its events, session and
    // replay key in the same request, not just its mapping.
    assert_eq!(count(&ch, "turmeric.events", &a.ch, &late).await, 0);
    assert_eq!(session_rows(&ch, &a.ch, &late_session).await, 0);
    let late_loaded =
        replay::load_chunk(&storage, &a.ch, &late_session, "00000000-chunk", &lookup).await;
    assert!(
        matches!(
            late_loaded,
            Err(turmeric_objects::replay::ReplayError::Crypto(_))
        ),
        "late replay still readable: {late_loaded:?}"
    );
    // Project B keeps the shared distinct id, its session, its replay index
    // row and its mapping. A's index row, which named the person, is gone.
    assert_eq!(count(&ch, "turmeric.events", &b.ch, anon).await, 1);
    assert_eq!(session_rows(&ch, &b.ch, &session).await, 1);
    assert_eq!(replay_rows(&ch, &a.ch, &session).await, 0);
    assert_eq!(replay_rows(&ch, &b.ch, &session).await, 1);
    assert_eq!(live_mappings(&ch, &b.ch, person).await, 1);

    let audits = control
        .list_audit(&AuditFilter {
            project: Some(a.project),
            ..AuditFilter::default()
        })
        .await
        .unwrap();
    assert!(
        audits.iter().any(|row| row.action == "erasure.request"),
        "{audits:?}"
    );

    let stored: Option<serde_json::Value> =
        sqlx::query_scalar("SELECT result FROM query_jobs WHERE id = $1")
            .bind(job_id)
            .fetch_one(control.pool())
            .await
            .unwrap();
    assert!(stored.is_none(), "erased result still stored: {stored:?}");
    let state: String = sqlx::query_scalar("SELECT state FROM query_jobs WHERE id = $1")
        .bind(job_id)
        .fetch_one(control.pool())
        .await
        .unwrap();
    assert_eq!(state, "failed");

    // The GET of a failed query job is the read a client would make. It must
    // not carry the old count.
    let (_, problem) = send(
        &app,
        &a.token,
        "GET",
        &format!("/api/v1/projects/{}/queries/{job_id}", a.project),
        None,
    )
    .await;
    assert_eq!(problem["code"], "result_invalidated", "{problem}");
    assert!(problem.get("result").is_none(), "{problem}");
}
