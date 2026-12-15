//! Real database router smoke: HTTP-created resources feed the edge contract.
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use turmeric_api::{AppState, router};
use turmeric_control::{Actor, Control, NewApiToken, Role, Scope};
use uuid::Uuid;

fn app(control: Control) -> Router {
    router(AppState {
        control,
        sdk: None,
        clickhouse: clickhouse::Client::default(),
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
async fn send(
    app: &Router,
    method: &str,
    path: &str,
    token: &str,
    body: Value,
) -> (StatusCode, Value) {
    send_with(app, method, path, token, None, body).await
}
/// [`send`] with `If-Match: *`, the precondition an update, delete or revoke of an
/// existing resource needs when the test does not pin a version.
async fn send_if_match(
    app: &Router,
    method: &str,
    path: &str,
    token: &str,
    body: Value,
) -> (StatusCode, Value) {
    send_with(app, method, path, token, Some("*"), body).await
}
async fn send_with(
    app: &Router,
    method: &str,
    path: &str,
    token: &str,
    if_match: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(if_match) = if_match {
        request = request.header(header::IF_MATCH, if_match);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    if status.is_client_error() {
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/problem+json"
        );
    }
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn definition(kind: &str, value: &str) -> Value {
    match kind {
        "virtual-events" => json!({"matchers":[{"event":value,"filters":[]}]}),
        "property-rules" => {
            json!({"expression":{"op":"lower","value":{"op":"literal","value":{"type":"string","value":value}}}})
        }
        "lookup-tables" => json!({"source":{"source":"event","key":value},"value_type":"string"}),
        "endpoint-patterns" => json!({}),
        _ => unreachable!(),
    }
}
#[tokio::test]
async fn resource_lifecycle_and_isolation() {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert_ne!(
                std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
                Ok("1")
            );
            return;
        }
    };
    let c = Control::connect(&url).await.unwrap();
    c.migrate().await.unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let bootstrap = c
        .create_org(&format!("boot-{suffix}"), "Bootstrap", &Actor::Platform)
        .await
        .unwrap();
    let token = c
        .create_api_token(
            NewApiToken {
                org: bootstrap.id,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: None,
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap()
        .plaintext;
    let a = app(c.clone());
    let (status, org) = send(
        &a,
        "POST",
        "/api/v1/orgs",
        &token,
        json!({"slug":format!("http-{suffix}"),"name":"HTTP"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let org = org["id"].as_str().unwrap();
    let base = format!("/api/v1/orgs/{org}");
    let (status, member) = send(
        &a,
        "POST",
        &format!("{base}/members"),
        &token,
        json!({"user_id":"owner","email":"owner@example.test","role":"owner"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(
        send_if_match(
            &a,
            "DELETE",
            &format!("{base}/members/owner"),
            &token,
            Value::Null
        )
        .await
        .0,
        StatusCode::CONFLICT
    );
    let (status,project)=send(&a,"POST",&format!("{base}/projects"),&token,json!({"slug":"web","name":"Web","ch_project_id":format!("http-{suffix}"),"origins":["https://example.test"]})).await;
    assert_eq!(status, StatusCode::CREATED);
    let id = project["project"]["id"].as_str().unwrap();
    let project_path = format!("/api/v1/projects/{id}");
    assert_eq!(project["settings"]["timezone"], "UTC");
    let timezone_patch = json!({"settings":{"timezone":"Europe/Berlin"}});
    assert_eq!(
        send_if_match(&a, "PATCH", &project_path, &token, timezone_patch.clone())
            .await
            .0,
        StatusCode::OK
    );
    let (status, read) = send(&a, "GET", &project_path, &token, Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(read["settings"]["timezone"], "Europe/Berlin");
    let audit = c
        .list_audit(&turmeric_control::AuditFilter {
            project: Some(Uuid::parse_str(id).unwrap()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(audit.iter().any(|row| row.action == "project.update"
        && row.details["timezone"] == "Europe/Berlin"));
    let invalid_zone = json!({"settings":{"timezone":"Mars/Olympus"}});
    let (status, problem) =
        send_if_match(&a, "PATCH", &project_path, &token, invalid_zone.clone()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(problem["status"], 400);
    assert!(problem["detail"].as_str().unwrap().contains("timezone"));
    let (_, read) = send(&a, "GET", &project_path, &token, Value::Null).await;
    assert_eq!(read["settings"]["timezone"], "Europe/Berlin");
    let (status, _) = send(&a, "POST", &format!("{base}/projects"), &token,
        json!({"slug":"invalid-zone","name":"Invalid","ch_project_id":format!("invalid-{suffix}"),"origins":["https://example.test"],"settings":{"timezone":"Mars/Olympus"}})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, created) = send(&a, "POST", &format!("{base}/projects"), &token,
        json!({"slug":"berlin","name":"Berlin","ch_project_id":format!("berlin-{suffix}"),"origins":["https://example.test"],"settings":{"timezone":"Europe/Berlin"}})).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["settings"]["timezone"], "Europe/Berlin");
    let first_kid = project["signing_key"]["kid"].clone();
    assert!(project["signing_key"].get("key_bytes").is_none());
    let (status, credential) = send(
        &a,
        "POST",
        &format!("{project_path}/edge-credentials"),
        &token,
        json!({"name":"edge"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let secret = credential["secret"].as_str().unwrap();
    let edge = |secret: &str| {
        Request::builder()
            .uri("/api/v1/edge/config")
            .header(header::AUTHORIZATION, format!("Bearer {secret}"))
            .header(turmeric_api::edge::PROJECT_HEADER, id)
            .body(Body::empty())
            .unwrap()
    };
    let response = a.clone().oneshot(edge(secret)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let (_, rotated) = send(
        &a,
        "POST",
        &format!("{project_path}/signing-keys:rotate"),
        &token,
        Value::Null,
    )
    .await;
    assert_ne!(rotated["kid"], first_kid);
    let response = a.clone().oneshot(edge(secret)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let edge_json: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap();
    assert!(
        edge_json
            .to_string()
            .contains(rotated["kid"].as_str().unwrap())
    );
    let (_, listing) = send(
        &a,
        "GET",
        &format!("{project_path}/edge-credentials"),
        &token,
        Value::Null,
    )
    .await;
    assert!(!listing.to_string().contains(secret));
    assert!(listing[0].get("secret").is_none());
    let viewer = c
        .add_member(
            org.parse().unwrap(),
            "viewer",
            "viewer@example.test",
            Role::Viewer,
            &Actor::Platform,
        )
        .await
        .unwrap();
    let viewer_token = c
        .create_api_token(
            NewApiToken {
                org: org.parse().unwrap(),
                actor: Actor::Member(viewer.id),
                scopes: vec![Scope::ProjectsRead],
                project: None,
                min_role: Role::Viewer,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    assert_eq!(
        send(
            &a,
            "POST",
            &format!("{base}/projects"),
            &viewer_token.plaintext,
            json!({})
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    let owner_token = c
        .create_api_token(
            NewApiToken {
                org: org.parse().unwrap(),
                actor: Actor::Member(member["id"].as_str().unwrap().parse().unwrap()),
                scopes: Scope::ALL.to_vec(),
                project: None,
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let other = format!("/api/v1/orgs/{}", bootstrap.id);
    for resource in [
        "members",
        "service-accounts",
        "api-tokens",
        "projects",
        "audit",
    ] {
        assert_eq!(
            send(
                &a,
                "GET",
                &format!("{other}/{resource}"),
                &owner_token.plaintext,
                Value::Null
            )
            .await
            .0,
            StatusCode::NOT_FOUND
        );
    }
    let foreign = c
        .create_project(
            turmeric_control::NewProject {
                org_id: bootstrap.id,
                slug: "foreign".into(),
                name: "Foreign".into(),
                ch_project_id: format!("foreign-{suffix}"),
                origins: vec!["https://foreign.test".into()],
                settings: Default::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    for resource in ["", "/signing-keys", "/edge-credentials"] {
        assert_eq!(
            send(
                &a,
                "GET",
                &format!("/api/v1/projects/{}{resource}", foreign.project.id),
                &owner_token.plaintext,
                Value::Null
            )
            .await
            .0,
            StatusCode::NOT_FOUND
        );
    }
    let (status, account) = send(
        &a,
        "POST",
        &format!("{base}/service-accounts"),
        &token,
        json!({"name":"bot"}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(
        send_if_match(
            &a,
            "PATCH",
            &format!(
                "{base}/service-accounts/{}",
                account["id"].as_str().unwrap()
            ),
            &token,
            json!({"disabled":true})
        )
        .await
        .0,
        StatusCode::OK
    );
    let (status,issued)=send(&a,"POST",&format!("{base}/api-tokens"),&token,json!({"actor":{"type":"member","id":member["id"]},"scopes":["projects:read"],"min_role":"viewer","project":id})).await;
    assert_eq!(status, StatusCode::CREATED);
    let plaintext = issued["plaintext"].as_str().unwrap();
    assert_eq!(
        send(&a, "GET", &project_path, plaintext, Value::Null)
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        send_if_match(
            &a,
            "PATCH",
            &project_path,
            plaintext,
            timezone_patch.clone()
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send_if_match(
            &a,
            "PATCH",
            &format!("/api/v1/projects/{}", foreign.project.id),
            plaintext,
            timezone_patch
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    let (_, listing) = send(
        &a,
        "GET",
        &format!("{base}/api-tokens"),
        &token,
        Value::Null,
    )
    .await;
    assert!(!listing.to_string().contains(plaintext));
    assert_eq!(
        send_if_match(
            &a,
            "DELETE",
            &format!("{base}/api-tokens/{}", issued["id"].as_str().unwrap()),
            &token,
            Value::Null
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        send(&a, "GET", &project_path, plaintext, Value::Null)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        send_if_match(
            &a,
            "PATCH",
            &project_path,
            &token,
            json!({"name":"Renamed","origins":["https://updated.test"]})
        )
        .await
        .0,
        StatusCode::OK
    );
    let (_, updated) = send(&a, "GET", &project_path, &token, Value::Null).await;
    assert_eq!(updated["project"]["name"], "Renamed");
    assert_eq!(updated["origins"], json!(["https://updated.test"]));
    let (_, audit) = send(
        &a,
        "GET",
        &format!("{base}/audit?project={id}"),
        &token,
        Value::Null,
    )
    .await;
    assert!(
        audit
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["project"] == id)
    );
    assert_eq!(
        send_if_match(
            &a,
            "POST",
            &format!(
                "{project_path}/signing-keys/{}/revoke",
                first_kid.as_str().unwrap()
            ),
            &token,
            Value::Null
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        send_if_match(
            &a,
            "DELETE",
            &format!(
                "{project_path}/edge-credentials/{}",
                credential["id"].as_str().unwrap()
            ),
            &token,
            Value::Null
        )
        .await
        .0,
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        a.oneshot(edge(secret)).await.unwrap().status(),
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn definitions_crud() {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert_ne!(
                std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
                Ok("1")
            );
            return;
        }
    };
    let c = Control::connect(&url).await.unwrap();
    c.migrate().await.unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = c
        .create_org(&format!("defs-{suffix}"), "Definitions", &Actor::Platform)
        .await
        .unwrap();
    let token = c
        .create_api_token(
            NewApiToken {
                org: org.id,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: None,
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap()
        .plaintext;
    let a = app(c.clone());
    let (_, project) = send(&a, "POST", &format!("/api/v1/orgs/{}/projects", org.id), &token, json!({"slug":"defs","name":"Definitions","ch_project_id":format!("defs-{suffix}"),"origins":["https://example.test"]})).await;
    let id = project["project"]["id"].as_str().unwrap();
    let project_id = Uuid::parse_str(id).unwrap();
    let account = c
        .create_service_account(org.id, "reader", &Actor::Platform)
        .await
        .unwrap();
    let read_token = c
        .create_api_token(
            NewApiToken {
                org: org.id,
                actor: Actor::ServiceAccount(account.id),
                scopes: vec![Scope::DefinitionRead],
                project: Some(project_id),
                min_role: Role::Viewer,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap()
        .plaintext;
    let (_, other) = send(&a, "POST", &format!("/api/v1/orgs/{}/projects", org.id), &token, json!({"slug":"other","name":"Other","ch_project_id":format!("other-{suffix}"),"origins":["https://example.test"]})).await;
    let other_id = other["project"]["id"].as_str().unwrap();
    for kind in [
        "virtual-events",
        "property-rules",
        "lookup-tables",
        "endpoint-patterns",
    ] {
        let base = format!("/api/v1/projects/{id}/definitions/{kind}");
        // Endpoint patterns are addressed by their URL-encoded pattern.
        let (encoded, name) = if kind == "endpoint-patterns" {
            ("%2Fusers%2F%3Aid", "/users/:id")
        } else {
            ("test", "test")
        };
        let path = format!("{base}/{encoded}");
        assert_eq!(
            send(&a, "PUT", &path, &read_token, json!({"definition":{}}))
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send(
                &a,
                "GET",
                &format!("/api/v1/projects/{other_id}/definitions/{kind}"),
                &read_token,
                Value::Null
            )
            .await
            .0,
            StatusCode::NOT_FOUND
        );
        for invalid in [Value::Null, json!([]), json!("string"), json!(1)] {
            assert_eq!(
                send(&a, "PUT", &path, &token, json!({"definition":invalid}))
                    .await
                    .0,
                StatusCode::BAD_REQUEST
            );
        }
        let invalid_documents = match kind {
            "virtual-events" => vec![
                json!({"matchers":[]}),
                json!({"matchers":[{"event":"click","filters":[{"source":"event","key":"x","operator":"contains","values":[{"type":"number","value":1}]}]}]}),
            ],
            "property-rules" => vec![
                json!({"expression":{"op":"sql","sql":"SELECT 1"}}),
                json!({"expression":{"op":"lower","value":{"op":"literal","value":{"type":"number","value":1}}}}),
                json!({"expression":{"op":"literal","value":{"type":"string","value":"x","sql":"SELECT 1"}}}),
            ],
            "lookup-tables" => vec![
                json!({"source":{"source":"event","key":"derived:missing"},"value_type":"string"}),
            ],
            _ => vec![json!({"sql":"SELECT 1"})],
        };
        for invalid in invalid_documents
            .into_iter()
            .chain([json!({"sql":"SELECT 1"})])
        {
            assert_eq!(
                send(&a, "PUT", &path, &token, json!({"definition":invalid}))
                    .await
                    .0,
                StatusCode::BAD_REQUEST
            );
        }
        let rows = if kind == "lookup-tables" {
            json!({"key":{"type":"string","value":"value"},"removed":{"type":"string","value":"removed"}})
        } else {
            assert_eq!(
                send(
                    &a,
                    "PUT",
                    &path,
                    &token,
                    json!({"definition":{},"rows":{"key":"value"}})
                )
                .await
                .0,
                StatusCode::BAD_REQUEST
            );
            json!({})
        };
        let (status, first) = send(
            &a,
            "PUT",
            &path,
            &token,
            json!({"definition":definition(kind, "test"),"rows":rows}),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(first["name"], name);
        assert_eq!(first["version"], 1);
        assert_eq!(send(&a, "GET", &path, &token, Value::Null).await.1, first);
        assert_eq!(
            send(&a, "GET", &path, &read_token, Value::Null).await.1,
            first
        );
        assert_eq!(
            send(
                &a,
                "GET",
                &format!("/api/v1/projects/{other_id}/definitions/{kind}"),
                &token,
                Value::Null
            )
            .await
            .1,
            json!([])
        );
        assert_eq!(
            send(&a, "GET", &base, &token, Value::Null).await.1,
            json!([first.clone()])
        );
        // An endpoint pattern's document is always `{}`, so restating it replays the
        // stored one: same version, same stamp.
        let replay = kind == "endpoint-patterns";
        let (status, second) = send_if_match(
            &a,
            "PUT",
            &path,
            &token,
            json!({"definition":definition(kind, "updated")}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        if replay {
            assert_eq!(second, first);
        } else {
            assert_eq!(second["version"], 2);
            assert!(second["updated_at"].as_str().unwrap() > first["updated_at"].as_str().unwrap());
        }
        assert_eq!(
            send_if_match(&a, "DELETE", &path, &token, Value::Null)
                .await
                .0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            send(&a, "GET", &path, &token, Value::Null).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            send(&a, "DELETE", &path, &token, Value::Null).await.0,
            StatusCode::NOT_FOUND
        );
        let (_, again) = send(
            &a,
            "PUT",
            &path,
            &token,
            json!({"definition":definition(kind, "test")}),
        )
        .await;
        assert_eq!(again["id"], first["id"]);
        assert_eq!(again["version"], if replay { 3 } else { 4 });
        let audits: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_log WHERE resource_id = $1 AND action IN ('definition.put', 'definition.delete')").bind(Uuid::parse_str(first["id"].as_str().unwrap()).unwrap()).fetch_one(c.pool()).await.unwrap();
        assert_eq!(audits, if replay { 3 } else { 4 });
        if kind == "lookup-tables" {
            let tombstones: i64 = sqlx::query_scalar("SELECT count(*) FROM definition_lookup_rows WHERE definition_id = $1 AND deleted AND version = 4").bind(Uuid::parse_str(first["id"].as_str().unwrap()).unwrap()).fetch_one(c.pool()).await.unwrap();
            assert_eq!(tombstones, 2);
        }
    }
}

#[tokio::test]
async fn http_definition_mirror_and_row_policies() {
    let (Ok(pg), Ok(ch)) = (
        std::env::var("TURMERIC_DATABASE_URL"),
        std::env::var("TURMERIC_CLICKHOUSE_URL"),
    ) else {
        assert_ne!(
            std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
            Ok("1")
        );
        return;
    };
    let c = Control::connect(&pg).await.unwrap();
    c.migrate().await.unwrap();
    let admin = clickhouse::Client::default().with_url(&ch);
    turmeric_store::migrate(&admin, &c).await.unwrap();
    let suffix = Uuid::new_v4().simple().to_string();
    let org = c
        .create_org(&format!("mirror-{suffix}"), "Mirror", &Actor::Platform)
        .await
        .unwrap();
    let mut projects = Vec::new();
    for label in ["a", "b"] {
        projects.push(
            c.create_project(
                turmeric_control::NewProject {
                    org_id: org.id,
                    slug: label.into(),
                    name: label.into(),
                    ch_project_id: format!("mirror-{label}-{suffix}"),
                    origins: vec!["https://example.test".into()],
                    settings: turmeric_control::ProjectSettings::default(),
                },
                &Actor::Platform,
            )
            .await
            .unwrap()
            .project,
        );
    }
    let token = c
        .create_api_token(
            NewApiToken {
                org: org.id,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: None,
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap()
        .plaintext;
    let app = app(c.clone());
    let mut mirror = turmeric_store::definitions::Mirror::default();
    #[derive(clickhouse::Row, serde::Deserialize, Debug, PartialEq)]
    struct State {
        version: u64,
        deleted: u8,
    }
    for (kind, table) in [
        ("virtual-events", "virtual_events"),
        ("property-rules", "property_rules"),
        ("lookup-tables", "lookup_tables"),
        ("endpoint-patterns", "endpoint_patterns"),
    ] {
        let path = format!(
            "/api/v1/projects/{}/definitions/{kind}/test%3F%3F%3Ffields",
            projects[0].id
        );
        // Exceed ClickHouse's 256 KiB formatted-insert buffer for both parent
        // definitions and lookup values, while staying within the HTTP limit.
        let payload = format!("/search?q=??fields{}", "x".repeat(300_000));
        // Version 2 changes the document, so it is an update, not an identical replay.
        let revised = format!("{payload}&v=2");
        // An endpoint pattern's document is always `{}`: restating it replays the stored
        // one and writes no version, so every later version is one lower.
        let replay = kind == "endpoint-patterns";
        for (version, method) in [(1, "PUT"), (2, "PUT"), (3, "DELETE"), (4, "PUT")] {
            let sent = if version == 2 { &revised } else { &payload };
            let rows = if kind == "lookup-tables" && version == 1 {
                json!({"removed": {"type":"string","value":"removed"}, "kept": {"type":"string","value":sent}})
            } else if kind == "lookup-tables" {
                json!({"kept": {"type":"string","value":sent}})
            } else {
                json!({})
            };
            let body = json!({"definition":definition(kind, sent), "rows":rows});
            // Versions 2 and 3 act on the live definition, so they name its version with
            // `*`. The creates (1 and 4) address an absent definition, where a
            // precondition never holds.
            let (status, _) = if matches!(version, 2 | 3) {
                send_if_match(&app, method, &path, &token, body).await
            } else {
                send(&app, method, &path, &token, body).await
            };
            assert_eq!(
                status,
                match version {
                    1 | 4 => StatusCode::CREATED,
                    2 => StatusCode::OK,
                    _ => StatusCode::NO_CONTENT,
                }
            );
            let stored = if replay && version > 1 {
                version - 1
            } else {
                version
            };
            mirror.poll(&c, &admin).await.unwrap();
            // Replaying the inclusive boundary must not revive a removed key.
            mirror.poll(&c, &admin).await.unwrap();
            let state = admin
                .query(&format!(
                    "SELECT version, deleted FROM turmeric.{table} FINAL WHERE project_id = ?"
                ))
                .bind(&projects[0].ch_project_id)
                .fetch_one::<State>()
                .await
                .unwrap();
            assert_eq!(
                state,
                State {
                    version: stored,
                    deleted: u8::from(method == "DELETE")
                }
            );
            let key = if table == "endpoint_patterns" {
                "pattern"
            } else {
                "name"
            };
            let name = admin
                .query(&format!(
                    "SELECT {key} FROM turmeric.{table} FINAL WHERE project_id = ?"
                ))
                .bind(&projects[0].ch_project_id)
                .fetch_one::<String>()
                .await
                .unwrap();
            assert_eq!(name, "test???fields");
            if method != "DELETE" && matches!(table, "virtual_events" | "property_rules") {
                let document = admin
                    .query(&format!(
                        "SELECT definition FROM turmeric.{table} FINAL WHERE project_id = ?"
                    ))
                    .bind(&projects[0].ch_project_id)
                    .fetch_one::<String>()
                    .await
                    .unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&document).unwrap(),
                    definition(kind, sent)
                );
            }
            if kind == "lookup-tables" && method != "DELETE" {
                let value = admin.query("SELECT value FROM turmeric.lookup_rows FINAL WHERE project_id = ? AND key = 'kept'")
                    .bind(&projects[0].ch_project_id).fetch_one::<String>().await.unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&value).unwrap(),
                    json!({"type":"string","value":sent})
                );
            }
            if kind == "lookup-tables" {
                let removed = admin.query("SELECT version, deleted FROM turmeric.lookup_rows FINAL WHERE project_id = ? AND key = 'removed'")
                    .bind(&projects[0].ch_project_id).fetch_one::<State>().await.unwrap();
                assert_eq!(
                    removed,
                    State {
                        version,
                        deleted: u8::from(version != 1)
                    }
                );
            }
        }
    }
    for project in &projects {
        turmeric_chaccess::ensure_project(&admin, project)
            .await
            .unwrap();
        let credentials = turmeric_chaccess::ensure_project(&admin, project)
            .await
            .unwrap();
        let reader = clickhouse::Client::default()
            .with_url(&ch)
            .with_user(credentials.user)
            .with_password(credentials.password);
        for table in [
            "virtual_events",
            "property_rules",
            "lookup_tables",
            "endpoint_patterns",
            "lookup_rows",
        ] {
            let count = reader
                .query(&format!(
                    "SELECT count() FROM turmeric.{table} FINAL WHERE project_id = ?"
                ))
                .bind(&projects[0].ch_project_id)
                .fetch_one::<u64>()
                .await
                .unwrap();
            assert_eq!(
                count,
                if project.id == projects[0].id {
                    if table == "lookup_rows" { 2 } else { 1 }
                } else {
                    0
                }
            );
        }
    }
    // A failed insert must not advance the watermark: the retry re-sends the
    // row that the failed poll left unsynced.
    let retry_path = format!(
        "/api/v1/projects/{}/definitions/virtual-events/retry",
        projects[0].id
    );
    // The first PUT creates the definition; the second replaces it under `If-Match: *`.
    let (status, created) = send(
        &app,
        "PUT",
        &retry_path,
        &token,
        json!({"definition":definition("virtual-events", "5")}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["version"], 1);
    let (status, updated) = send_if_match(
        &app,
        "PUT",
        &retry_path,
        &token,
        json!({"definition":definition("virtual-events", "6")}),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(updated["version"], 2);
    let unavailable = clickhouse::Client::default().with_url("http://127.0.0.1:1");
    assert!(mirror.poll(&c, &unavailable).await.is_err());
    let unsynced = admin
        .query("SELECT count() FROM turmeric.virtual_events FINAL WHERE project_id = ? AND name = 'retry'")
        .bind(&projects[0].ch_project_id)
        .fetch_one::<u64>()
        .await
        .unwrap();
    assert_eq!(unsynced, 0);
    mirror.poll(&c, &admin).await.unwrap();
    let retried = admin
        .query("SELECT version, deleted FROM turmeric.virtual_events FINAL WHERE project_id = ? AND name = 'retry'")
        .bind(&projects[0].ch_project_id)
        .fetch_one::<State>()
        .await
        .unwrap();
    assert_eq!(
        retried,
        State {
            version: 2,
            deleted: 0
        }
    );
    // A restarted worker rebuilds the same latest state from retained PG rows
    // and must not revive the removed lookup key.
    turmeric_store::definitions::Mirror::default()
        .poll(&c, &admin)
        .await
        .unwrap();
    for (table, key) in [
        ("virtual_events", "name"),
        ("property_rules", "name"),
        ("lookup_tables", "name"),
        ("endpoint_patterns", "pattern"),
    ] {
        let state = admin
            .query(&format!(
                "SELECT version, deleted FROM turmeric.{table} FINAL WHERE project_id = ? AND {key} = ?"
            ))
            .bind(&projects[0].ch_project_id)
            .bind("test???fields")
            .fetch_one::<State>()
            .await
            .unwrap();
        assert_eq!(
            state,
            State {
                version: if table == "endpoint_patterns" { 3 } else { 4 },
                deleted: 0
            }
        );
    }
    let removed = admin
        .query("SELECT version, deleted FROM turmeric.lookup_rows FINAL WHERE project_id = ? AND key = 'removed'")
        .bind(&projects[0].ch_project_id)
        .fetch_one::<State>()
        .await
        .unwrap();
    assert_eq!(
        removed,
        State {
            version: 4,
            deleted: 1
        }
    );
    // Equal timestamps spanning multiple pages require the UUID tie-breaker.
    sqlx::query("INSERT INTO definitions (id, project_id, kind, name, definition, version, updated_at) SELECT gen_random_uuid(), $1, 'virtual-events', 'boundary-' || i, '{}'::jsonb, 1, '2090-01-01'::timestamptz FROM generate_series(1, 130) i")
        .bind(projects[0].id).execute(c.pool()).await.unwrap();
    mirror.poll(&c, &admin).await.unwrap();
    let count = admin.query("SELECT count() FROM turmeric.virtual_events FINAL WHERE project_id = ? AND startsWith(name, 'boundary-')")
        .bind(&projects[0].ch_project_id).fetch_one::<u64>().await.unwrap();
    assert_eq!(count, 130);
}
