//! Scoped authorization on the existing read routes, against real services.
//! Each test creates its own orgs, projects and object keys. Without the
//! service URLs these return with a skip notice; `TURMERIC_REQUIRE_SERVICES=1`
//! makes a missing service fatal.
#[path = "support.rs"]
mod support;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use chrono::Utc;
use serde_json::{Value, json};
use tower::ServiceExt as _;
use turmeric_api::{AppState, router};
use turmeric_control::{
    Actor, AuditFilter, Control, NewApiToken, NewProject, Project, Role, Scope,
};
use turmeric_objects::{Storage, StorageConfig, sourcemap_key};
use turmeric_protocol::ingested::{IngestedBatch, IngestedEvent};
use uuid::Uuid;

fn service(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("{name} must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: {name} not set");
            None
        }
    }
}

fn storage(endpoint: String) -> Storage {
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
    .expect("storage config")
}

fn test_app(
    control: Control,
    clickhouse: clickhouse::Client,
    readers: Option<turmeric_chaccess::ReaderFactory>,
    objects: Option<Storage>,
) -> axum::Router {
    router(AppState {
        control,
        sdk: None,
        clickhouse,
        readers,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects,
        kek_lookup: None,
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    })
}

async fn call(
    app: &axum::Router,
    method: &str,
    uri: &str,
    token: &str,
    body: Body,
) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(uri)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(body)
                .expect("request"),
        )
        .await
        .expect("router responds");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn project(control: &Control, org: Uuid, slug: &str, ch_project_id: &str) -> Project {
    control
        .create_project(
            NewProject {
                org_id: org,
                slug: slug.into(),
                name: slug.into(),
                ch_project_id: ch_project_id.into(),
                origins: vec![format!("https://{slug}.test")],
                settings: Default::default(),
            },
            &Actor::Platform,
        )
        .await
        .expect("project")
        .project
}

async fn token(
    control: &Control,
    org: Uuid,
    actor: Actor,
    scopes: Vec<Scope>,
    pin: Option<Uuid>,
    min_role: Role,
) -> String {
    control
        .create_api_token(
            NewApiToken {
                org,
                actor,
                scopes,
                project: pin,
                min_role,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("token")
        .plaintext
}

async fn service_account(control: &Control, org: Uuid) -> Uuid {
    control
        .create_service_account(org, "scoped", &Actor::Platform)
        .await
        .expect("service account")
        .id
}

async fn insert(ch: &clickhouse::Client, project: &str, event: &str) {
    let now = Utc::now();
    let batch = IngestedBatch {
        batch_id: format!("batch-{}", Uuid::new_v4()),
        project_id: project.into(),
        received_at: now,
        sent_at: now,
        skew_ms: 0,
        attempt: 1,
        token_session_id: "session".into(),
        token_user: None,
        events: vec![IngestedEvent {
            uuid: Uuid::new_v4(),
            event: event.into(),
            distinct_id: "anon-1".into(),
            session_id: "session".into(),
            client_ts: now,
            ts: now,
            properties: Default::default(),
            groups: Default::default(),
            release: "1.0.0".into(),
            trace_id: String::new(),
            span_id: String::new(),
        }],
    };
    turmeric_store::insert_batch(ch, &batch, &format!("token-{}", Uuid::new_v4()), 365)
        .await
        .expect("inserts the batch");
}

#[tokio::test]
async fn events_counts_and_isolation_follow_the_token() {
    let (Some(database), Some(ch_url)) = (
        service("TURMERIC_DATABASE_URL"),
        service("TURMERIC_CLICKHOUSE_URL"),
    ) else {
        return;
    };
    let control = Control::connect(&database).await.expect("control");
    control.migrate().await.expect("migrates control");
    let ch = turmeric_store::client(&ch_url, "default", "");
    turmeric_store::migrate(&ch, &control)
        .await
        .expect("migrates events");
    let suffix = Uuid::new_v4().simple().to_string();
    let org_a = control
        .create_org(&format!("scoped-a-{suffix}"), "A", &Actor::Platform)
        .await
        .expect("org A");
    let org_b = control
        .create_org(&format!("scoped-b-{suffix}"), "B", &Actor::Platform)
        .await
        .expect("org B");
    let a = project(&control, org_a.id, "web-a", &format!("ch-a-{suffix}")).await;
    let b = project(&control, org_b.id, "web-b", &format!("ch-b-{suffix}")).await;
    insert(&ch, &a.ch_project_id, "alpha").await;
    insert(&ch, &b.ch_project_id, "beta").await;
    let readers = support::readers(&[&a.ch_project_id, &b.ch_project_id]).await;
    let app = test_app(control.clone(), ch, readers, None);

    let sa_a = service_account(&control, org_a.id).await;
    let sa_b = service_account(&control, org_b.id).await;
    let pinned_a = token(
        &control,
        org_a.id,
        Actor::ServiceAccount(sa_a),
        vec![Scope::EventsRead],
        Some(a.id),
        Role::Viewer,
    )
    .await;
    let org_wide_a = token(
        &control,
        org_a.id,
        Actor::ServiceAccount(sa_a),
        vec![Scope::EventsRead],
        None,
        Role::Viewer,
    )
    .await;
    let foreign_b = token(
        &control,
        org_b.id,
        Actor::ServiceAccount(sa_b),
        vec![Scope::EventsRead],
        Some(b.id),
        Role::Viewer,
    )
    .await;

    let (status, page) = call(&app, "GET", "/api/v1/events", &pinned_a, Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["events"].as_array().unwrap().len(), 1);
    assert_eq!(page["events"][0]["event"], "alpha");
    let (status, pinned_page) = call(
        &app,
        "GET",
        &format!("/api/v1/events?project={}", a.ch_project_id),
        &pinned_a,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pinned_page["events"][0]["event"], "alpha");
    assert_eq!(
        call(
            &app,
            "GET",
            &format!("/api/v1/events?project={}", b.ch_project_id),
            &pinned_a,
            Body::empty()
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );

    assert_eq!(
        call(&app, "GET", "/api/v1/events", &org_wide_a, Body::empty())
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let (status, selected) = call(
        &app,
        "GET",
        &format!("/api/v1/events?project={}", a.ch_project_id),
        &org_wide_a,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(selected["events"][0]["event"], "alpha");
    assert_eq!(
        call(
            &app,
            "GET",
            &format!("/api/v1/events?project={}", b.ch_project_id),
            &org_wide_a,
            Body::empty()
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(
            &app,
            "GET",
            &format!("/api/v1/events?project={}", a.ch_project_id),
            &foreign_b,
            Body::empty()
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    let (status, own) = call(
        &app,
        "GET",
        &format!("/api/v1/events?project={}", b.ch_project_id),
        &foreign_b,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(own["events"][0]["event"], "beta");

    let (status, counts) = call(
        &app,
        "GET",
        &format!("/api/v1/events/counts?project={}", a.ch_project_id),
        &org_wide_a,
        Body::empty(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(counts["series"][0]["event"], "alpha");
    assert_eq!(
        call(
            &app,
            "GET",
            &format!("/api/v1/events/counts?project={}", b.ch_project_id),
            &pinned_a,
            Body::empty()
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(
            &app,
            "GET",
            "/api/v1/events/counts",
            &org_wide_a,
            Body::empty()
        )
        .await
        .0,
        StatusCode::BAD_REQUEST
    );

    // Replay read authorization runs before any index lookup.
    let session = Uuid::new_v4().to_string();
    assert_eq!(
        call(
            &app,
            "GET",
            &format!(
                "/api/v1/projects/{}/sessions/{session}/replay",
                a.ch_project_id
            ),
            &foreign_b,
            Body::empty()
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(
            &app,
            "GET",
            &format!(
                "/api/v1/projects/{}/sessions/{session}/replay",
                a.ch_project_id
            ),
            &pinned_a,
            Body::empty()
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );

    let revocable = control
        .create_api_token(
            NewApiToken {
                org: org_a.id,
                actor: Actor::Platform,
                scopes: vec![Scope::EventsRead],
                project: Some(a.id),
                min_role: Role::Viewer,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("revocable token");
    control
        .revoke_api_token(
            org_a.id,
            revocable.id,
            &turmeric_control::Precondition::unconditional(),
            &Actor::Platform,
        )
        .await
        .expect("revokes");
    assert_eq!(
        call(
            &app,
            "GET",
            "/api/v1/events",
            &revocable.plaintext,
            Body::empty()
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn mutations_require_their_scope_and_write_audit_rows() {
    let Some(database) = service("TURMERIC_DATABASE_URL") else {
        return;
    };
    let Some(endpoint) = service("TURMERIC_S3_ENDPOINT") else {
        return;
    };
    let control = Control::connect(&database).await.expect("control");
    control.migrate().await.expect("migrates control");
    let objects = storage(endpoint);
    let suffix = Uuid::new_v4().simple().to_string();
    let org_a = control
        .create_org(&format!("mut-a-{suffix}"), "A", &Actor::Platform)
        .await
        .expect("org A");
    let org_b = control
        .create_org(&format!("mut-b-{suffix}"), "B", &Actor::Platform)
        .await
        .expect("org B");
    let a = project(&control, org_a.id, "mut-a", &format!("mut-ch-a-{suffix}")).await;
    let b = project(&control, org_b.id, "mut-b", &format!("mut-ch-b-{suffix}")).await;
    let member = control
        .add_member(
            org_a.id,
            "writer",
            "writer@example.test",
            Role::Member,
            &Actor::Platform,
        )
        .await
        .expect("member");
    let viewer = control
        .add_member(
            org_a.id,
            "reader",
            "reader@example.test",
            Role::Viewer,
            &Actor::Platform,
        )
        .await
        .expect("viewer");
    let app = test_app(
        control.clone(),
        clickhouse::Client::default(),
        None,
        Some(objects.clone()),
    );

    let replay_read = token(
        &control,
        org_a.id,
        Actor::Member(member.id),
        vec![Scope::ReplayRead],
        Some(a.id),
        Role::Member,
    )
    .await;
    let replay_shred = token(
        &control,
        org_a.id,
        Actor::Member(member.id),
        vec![Scope::ReplayShred],
        Some(a.id),
        Role::Member,
    )
    .await;
    let sourcemaps = token(
        &control,
        org_a.id,
        Actor::Member(member.id),
        vec![Scope::SourcemapsWrite],
        Some(a.id),
        Role::Member,
    )
    .await;
    let events_only = token(
        &control,
        org_a.id,
        Actor::Member(member.id),
        vec![Scope::EventsRead],
        Some(a.id),
        Role::Member,
    )
    .await;
    let viewer_write = token(
        &control,
        org_a.id,
        Actor::Member(viewer.id),
        vec![Scope::SourcemapsWrite],
        Some(a.id),
        Role::Viewer,
    )
    .await;
    let foreign = token(
        &control,
        org_b.id,
        Actor::Platform,
        vec![Scope::ReplayShred, Scope::SourcemapsWrite],
        Some(b.id),
        Role::Owner,
    )
    .await;

    let session = Uuid::new_v4().to_string();
    let replay_path = format!(
        "/api/v1/projects/{}/sessions/{session}/replay",
        a.ch_project_id
    );
    assert_eq!(
        call(&app, "DELETE", &replay_path, &replay_read, Body::empty())
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&app, "DELETE", &replay_path, &replay_shred, Body::empty())
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        call(&app, "DELETE", &replay_path, &foreign, Body::empty())
            .await
            .0,
        StatusCode::NOT_FOUND
    );

    let release = format!("r-{suffix}");
    let map_path = format!(
        "/api/v1/projects/{}/releases/{release}/sourcemaps/assets/app.js.map",
        a.ch_project_id
    );
    assert_eq!(
        call(&app, "PUT", &map_path, &events_only, Body::from("no scope"))
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&app, "PUT", &map_path, &viewer_write, Body::from("viewer"))
            .await
            .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        call(&app, "PUT", &map_path, &foreign, Body::from("foreign"))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        call(&app, "PUT", &map_path, &sourcemaps, Body::from("map"))
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    let listed = format!(
        "/api/v1/projects/{}/releases/{release}/sourcemaps",
        a.ch_project_id
    );
    let (status, maps) = call(&app, "GET", &listed, &sourcemaps, Body::empty()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        maps,
        json!({"maps":[{"path": "assets/app.js.map", "size": 3}], "next_cursor": null})
    );
    assert_eq!(
        call(&app, "DELETE", &map_path, &sourcemaps, Body::empty())
            .await
            .0,
        StatusCode::NO_CONTENT
    );
    let key = sourcemap_key(&a.ch_project_id, &release, "assets/app.js.map").expect("key");
    assert!(objects.get(&key).await.is_err(), "map is deleted");

    let audit = control
        .list_audit(&AuditFilter {
            project: Some(a.id),
            ..Default::default()
        })
        .await
        .expect("audit rows");
    for action in ["replay.shred", "sourcemap.put", "sourcemap.delete"] {
        let row = audit
            .iter()
            .find(|row| row.action == action)
            .unwrap_or_else(|| panic!("missing audit action {action}"));
        assert_eq!(row.actor_type, "member");
        assert_eq!(row.actor_id, member.id.to_string());
        assert_eq!(row.project, Some(a.id));
    }
    assert!(
        audit.iter().all(|row| row.project == Some(a.id)),
        "project filter confines the audit listing"
    );
    assert!(
        audit
            .iter()
            .filter(|row| row.action == "replay.shred")
            .all(|row| row.actor_id == member.id.to_string()),
        "denied foreign shred did not write an audit row"
    );

    let before_failed = audit.len();
    let without_objects = test_app(control.clone(), clickhouse::Client::default(), None, None);
    assert_eq!(
        call(
            &without_objects,
            "DELETE",
            &replay_path,
            &replay_shred,
            Body::empty()
        )
        .await
        .0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    let after_failed = control
        .list_audit(&AuditFilter {
            project: Some(a.id),
            ..Default::default()
        })
        .await
        .expect("audit rows");
    assert_eq!(
        after_failed.len(),
        before_failed,
        "a failed mutation rolled its audit row back"
    );
}
