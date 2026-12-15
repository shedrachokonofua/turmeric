//! The edge config route against Postgres: each project gets its own signing
//! key, origins and remote config, and a revoked credential stops working on
//! the next request without a restart. Skips unless `TURMERIC_DATABASE_URL` is
//! set; `TURMERIC_REQUIRE_SERVICES=1` turns a missing database into a failure.

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode, header};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::json;
use tower::ServiceExt as _;
use turmeric_api::edge::PROJECT_HEADER;
use turmeric_api::{AppState, router};
use turmeric_control::{Control, NewProject, ProjectSettings};
use turmeric_token::remote_config;
use uuid::Uuid;

const API_TOKEN: &str = "api-token-that-must-not-work-on-the-edge-route";

fn database_url() -> Option<String> {
    match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => Some(url),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_DATABASE_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => None,
    }
}

fn app(control: Control) -> Router {
    router(AppState {
        control,
        sdk: None,
        clickhouse: clickhouse::Client::default().with_url("http://127.0.0.1:1"),
        readers: None,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: None,
        kek_lookup: None,
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    })
}

async fn get(
    app: &Router,
    credential: Option<&str>,
    project: Option<&str>,
) -> (StatusCode, HeaderMap, serde_json::Value) {
    let mut request = Request::builder().method("GET").uri("/api/v1/edge/config");
    if let Some(credential) = credential {
        request = request.header(header::AUTHORIZATION, format!("Bearer {credential}"));
    }
    if let Some(project) = project {
        request = request.header(PROJECT_HEADER, project);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).expect("request"))
        .await
        .expect("router responds");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let value = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, headers, value)
}

fn assert_problem(value: &serde_json::Value) {
    assert_eq!(value["status"], 401);
    assert_eq!(value["title"], "Unauthorized");
}

#[tokio::test]
async fn each_project_is_served_from_its_own_rows_and_revoke_is_immediate() {
    let Some(url) = database_url() else {
        eprintln!("skipping DB-backed edge config test");
        return;
    };
    let control = Control::connect(&url).await.expect("connect to Postgres");
    control.migrate().await.expect("migrate the control schema");
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(
            &format!("org-{suffix}"),
            "Edge service test",
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("create org");

    let mut settings_a = ProjectSettings {
        token_ttl_secs: 120,
        edge_config_max_age_secs: 15,
        consent_mode: "full".into(),
        remote_config_version: 9,
        ..ProjectSettings::default()
    };
    settings_a.remote_config["sample_rate"] = json!(0.25);
    let a = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: format!("a-{suffix}"),
                name: "Project A".into(),
                ch_project_id: format!("ch-a-{suffix}"),
                origins: vec!["https://b.example".into(), "https://a.example".into()],
                settings: settings_a,
            },
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("create project A");

    let mut settings_b = ProjectSettings {
        remote_config_version: 8,
        ..ProjectSettings::default()
    };
    settings_b.remote_config["canvas"] = json!(true);
    let b = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: format!("b-{suffix}"),
                name: "Project B".into(),
                ch_project_id: format!("ch-b-{suffix}"),
                origins: vec!["https://only-b.example".into()],
                settings: settings_b,
            },
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("create project B");

    let a_credential = control
        .create_edge_credential(a.project.id, "a", &turmeric_control::Actor::Platform)
        .await
        .expect("credential A");
    let b_credential = control
        .create_edge_credential(b.project.id, "b", &turmeric_control::Actor::Platform)
        .await
        .expect("credential B");
    let app = app(control.clone());

    let (status, headers, value) = get(
        &app,
        Some(&a_credential.secret),
        Some(&a.project.id.to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    let mut keys: Vec<&str> = value
        .as_object()
        .expect("object body")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        vec![
            "allowed_origins",
            "consent",
            "max_age_secs",
            "project",
            "remote_config",
            "sdk",
            "signing_key",
            "token_ttl_secs",
            "v",
        ]
    );
    assert_eq!(value["project"], a.project.ch_project_id);
    assert_eq!(value["signing_key"]["kid"], a.signing_key.kid);
    assert_eq!(
        value["signing_key"]["key"],
        URL_SAFE_NO_PAD.encode(&a.signing_key.key_bytes)
    );
    assert_eq!(
        value["allowed_origins"],
        json!(["https://a.example", "https://b.example"])
    );
    assert_eq!(value["token_ttl_secs"], 120);
    assert_eq!(value["max_age_secs"], 15);
    assert_eq!(value["consent"]["mode"], "full");
    let claims = remote_config::verify(
        value["remote_config"].as_str().expect("tmc1 string"),
        &|kid: &str| (kid == a.signing_key.kid).then(|| a.signing_key.key_bytes.clone()),
        &a.project.ch_project_id,
    )
    .expect("remote config verifies with the served key");
    assert_eq!(claims.version, 9);
    assert_eq!(claims.config["sample_rate"], 0.25);

    let (status, _, value) = get(
        &app,
        Some(&b_credential.secret),
        Some(&b.project.id.to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{value}");
    assert_eq!(value["project"], b.project.ch_project_id);
    assert_eq!(value["signing_key"]["kid"], b.signing_key.kid);
    assert_ne!(value["signing_key"]["kid"], a.signing_key.kid);
    assert_eq!(value["allowed_origins"], json!(["https://only-b.example"]));
    let claims = remote_config::verify(
        value["remote_config"].as_str().expect("tmc1 string"),
        &|kid: &str| (kid == b.signing_key.kid).then(|| b.signing_key.key_bytes.clone()),
        &b.project.ch_project_id,
    )
    .expect("project B remote config verifies");
    assert_eq!(claims.version, 8);
    assert_eq!(claims.config["canvas"], true);

    let (status, _, value) = get(
        &app,
        Some(&b_credential.secret),
        Some(&a.project.id.to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_problem(&value);

    let (status, _, value) = get(
        &app,
        Some(&a_credential.secret),
        Some(&Uuid::new_v4().to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_problem(&value);

    let (status, _, value) = get(&app, Some(&a_credential.secret), Some("not-a-uuid")).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_problem(&value);

    let (status, _, value) = get(&app, Some(&a_credential.secret), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_problem(&value);

    let (status, _, value) = get(&app, Some(API_TOKEN), Some(&a.project.id.to_string())).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_problem(&value);

    let (status, _, _) = get(
        &app,
        Some(&b_credential.secret),
        Some(&b.project.id.to_string()),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "project B keeps working");

    control
        .revoke_edge_credential(
            a.project.id,
            a_credential.credential.id,
            &turmeric_control::Precondition::unconditional(),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("revoke credential A");
    let (status, _, value) = get(
        &app,
        Some(&a_credential.secret),
        Some(&a.project.id.to_string()),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "a revoked credential stops working on the next request"
    );
    assert_problem(&value);
}
