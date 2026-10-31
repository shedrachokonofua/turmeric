//! Project routing, key lifecycle and origin isolation against Postgres.
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use std::{sync::Arc, time::Duration};
use tower::ServiceExt;
use turmeric_control::{Actor, Control, NewProject, ProjectCache, ProjectPatch, ProjectSettings};
use turmeric_ingest::{
    handler::{AppState, router},
    pipeline::Limits,
};
use turmeric_token::{Claims, mint};
use uuid::Uuid;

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
    let org = c.create_org(&suffix, "Test", &actor).await.unwrap();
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
    let state = AppState {
        limits: Arc::new(Limits {
            max_raw_bytes: 4096,
            max_decompressed_bytes: 4096,
            max_events_per_batch: 500,
            max_json_depth: 32,
        }),
        projects: Arc::new(ProjectCache::with_ttl(
            c.clone(),
            Duration::from_secs(3600),
        )),
        body_timeout: Duration::from_secs(1),
        jetstream: Some(async_nats::jetstream::new(nats)),
        max_raw_bytes: 4096,
        max_payload: 4096,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: None,
        replay: None,
        quota: None,
        replay_quota: None,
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
    let new = c.rotate_signing_key(b.project.id, &actor).await.unwrap();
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
    c.revoke_signing_key(b.project.id, &b.signing_key.kid, &actor)
        .await
        .unwrap();
    assert_eq!(post(&app, &valid, "https://b.test").await.0, StatusCode::OK);
    c.patch_project(
        b.project.id,
        ProjectPatch {
            origins: Some(vec!["https://new.test".into()]),
            ..Default::default()
        },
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
