//! Authenticated object lifecycle against real MinIO; no ClickHouse required.

#[path = "support.rs"]
mod support;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use turmeric_api::{router, sourcemaps::MAX_MAP_BYTES};
use turmeric_objects::{Storage, StorageConfig, sourcemap_key};

async fn app(
    project: &str,
    objects: Option<Storage>,
) -> (
    axum::Router,
    String,
    turmeric_control::Control,
    uuid::Uuid,
    uuid::Uuid,
) {
    let (state, token, project_id) =
        support::project_state(project, clickhouse::Client::default(), objects, None)
            .await
            .expect("database configured");
    let control = state.control.clone();
    let org_id = control
        .read_project(project_id)
        .await
        .unwrap()
        .project
        .org_id;
    (router(state), token, control, project_id, org_id)
}

async fn request(
    app: &axum::Router,
    method: &str,
    path: &str,
    token: &str,
    body: Body,
) -> axum::response::Response {
    app.clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(body)
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn json_body(response: axum::response::Response) -> Value {
    serde_json::from_slice(&to_bytes(response.into_body(), usize::MAX).await.unwrap()).unwrap()
}

#[tokio::test]
async fn authorization_and_key_validation_precede_storage_access() {
    let project = format!("dev-{}", uuid::Uuid::new_v4().simple());
    let (app, token, _, _, _) = app(&project, None).await;
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/api/v1/projects/{project}/releases/r/sourcemaps"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(response.headers()[header::WWW_AUTHENTICATE], "Bearer");
    for (method, suffix) in [
        ("GET", ""),
        ("PUT", "/js/app.js.map"),
        ("DELETE", "/js/app.js.map"),
    ] {
        for (path_project, presented, expected) in [
            (project.as_str(), "wrong", StatusCode::UNAUTHORIZED),
            ("other", token.as_str(), StatusCode::NOT_FOUND),
        ] {
            let response = request(
                &app,
                method,
                &format!("/api/v1/projects/{path_project}/releases/r/sourcemaps{suffix}"),
                presented,
                Body::empty(),
            )
            .await;
            assert_eq!(response.status(), expected);
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                "application/problem+json"
            );
            assert_eq!(json_body(response).await["status"], expected.as_u16());
        }
    }
    for path in [
        "../escape",
        "js//app.map",
        "https:%2F%2Fhost%2Fapp.map",
        "js/%2e%2e/app.map",
    ] {
        let response = request(
            &app,
            "PUT",
            &format!("/api/v1/projects/{project}/releases/r/sourcemaps/{path}"),
            token.as_str(),
            Body::empty(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{path}");
    }
    let response = request(
        &app,
        "GET",
        &format!("/api/v1/projects/{project}/releases/%2e%2e/sourcemaps"),
        token.as_str(),
        Body::empty(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn minio_upload_replace_cap_list_and_delete() {
    let endpoint = match std::env::var("TURMERIC_S3_ENDPOINT") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_S3_ENDPOINT required")
        }
        Err(_) => {
            eprintln!("skipping MinIO sourcemap test");
            return;
        }
    };
    let storage = Storage::new(&StorageConfig {
        endpoint,
        bucket: std::env::var("TURMERIC_S3_BUCKET").unwrap_or_else(|_| "turmeric-ci".into()),
        region: std::env::var("TURMERIC_S3_REGION").unwrap_or_else(|_| "us-east-1".into()),
        path_style: true,
        access_key_id: std::env::var("TURMERIC_S3_ACCESS_KEY_ID")
            .unwrap_or_else(|_| "minio".into()),
        secret_access_key: std::env::var("TURMERIC_S3_SECRET_ACCESS_KEY")
            .unwrap_or_else(|_| "minio-secret".into()),
    })
    .unwrap();
    let project = format!("maps-{}", uuid::Uuid::new_v4().simple());
    let (app, token, _, _, _) = app(&project, Some(storage.clone())).await;
    let base = format!("/api/v1/projects/{project}/releases/r/sourcemaps");
    let path = format!("{base}/assets/app.js.map");
    let key = sourcemap_key(&project, "r", "assets/app.js.map").unwrap();
    let foreign_key = sourcemap_key(&project, "r-other", "assets/app.js.map").unwrap();
    storage
        .put(&foreign_key, "foreign".into(), None)
        .await
        .unwrap();
    for body in ["first", "first", "replacement"] {
        assert_eq!(
            request(&app, "PUT", &path, &token, Body::from(body))
                .await
                .status(),
            StatusCode::NO_CONTENT
        );
        assert_eq!(storage.get(&key).await.unwrap().as_ref(), body.as_bytes());
        let response = request(&app, "GET", &base, &token, Body::empty()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            json_body(response).await,
            json!({"maps":[{"path":"assets/app.js.map", "size":body.len()}], "next_cursor": null})
        );
    }
    let exact = vec![b' '; MAX_MAP_BYTES];
    assert_eq!(
        request(&app, "PUT", &path, &token, Body::from(exact))
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    let response = request(
        &app,
        "PUT",
        &path,
        &token,
        Body::from(vec![b' '; MAX_MAP_BYTES + 1]),
    )
    .await;
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/problem+json"
    );
    assert_eq!(storage.get(&key).await.unwrap().len(), MAX_MAP_BYTES);
    // Streaming bodies without Content-Length must obey the same cap.
    let chunks = futures_util::stream::iter([
        Ok::<_, std::io::Error>(bytes::Bytes::from(vec![0; MAX_MAP_BYTES])),
        Ok(bytes::Bytes::from_static(b"x")),
    ]);
    assert_eq!(
        request(&app, "PUT", &path, &token, Body::from_stream(chunks))
            .await
            .status(),
        StatusCode::PAYLOAD_TOO_LARGE
    );
    for _ in 0..2 {
        assert_eq!(
            request(&app, "DELETE", &path, &token, Body::empty())
                .await
                .status(),
            StatusCode::NO_CONTENT
        );
    }
    assert!(storage.get(&key).await.unwrap_err().is_not_found());
    assert_eq!(
        json_body(request(&app, "GET", &base, &token, Body::empty()).await).await,
        json!({"maps":[], "next_cursor": null})
    );
    assert_eq!(
        storage.get(&foreign_key).await.unwrap().as_ref(),
        b"foreign"
    );
    storage.delete(&foreign_key).await.unwrap();
}
#[tokio::test]
async fn minio_listing_pages_the_fixed_release_exactly_once() {
    let endpoint = match std::env::var("TURMERIC_S3_ENDPOINT") {
        Ok(value) => value,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_S3_ENDPOINT required")
        }
        Err(_) => {
            eprintln!("skipping MinIO sourcemap pagination test");
            return;
        }
    };
    let storage = Storage::new(&StorageConfig {
        endpoint,
        bucket: std::env::var("TURMERIC_S3_BUCKET").unwrap_or_else(|_| "turmeric-ci".into()),
        region: std::env::var("TURMERIC_S3_REGION").unwrap_or_else(|_| "us-east-1".into()),
        path_style: true,
        access_key_id: std::env::var("TURMERIC_S3_ACCESS_KEY_ID")
            .unwrap_or_else(|_| "minio".into()),
        secret_access_key: std::env::var("TURMERIC_S3_SECRET_ACCESS_KEY")
            .unwrap_or_else(|_| "minio-secret".into()),
    })
    .unwrap();
    let project = format!("maps-{}", uuid::Uuid::new_v4().simple());
    let (app, token, control, project_id, org_id) = app(&project, Some(storage.clone())).await;
    let base = format!("/api/v1/projects/{project}/releases/r/sourcemaps");
    let foreign = format!("maps-{}", uuid::Uuid::new_v4().simple());
    let mut keys = Vec::new();
    for index in 0..1001 {
        let path = format!("m/{index:04}.map");
        let key = sourcemap_key(&project, "r", &path).unwrap();
        storage.put(&key, "x".into(), None).await.unwrap();
        keys.push(key);
    }
    let foreign_release = sourcemap_key(&project, "r-other", "m/0000.map").unwrap();
    let foreign_project = sourcemap_key(&foreign, "r", "m/0000.map").unwrap();
    for key in [&foreign_release, &foreign_project] {
        storage.put(key, "foreign".into(), None).await.unwrap();
    }

    let seen = walk(&app, &base, &token, 1000, &mut |pages, len| {
        assert!(len <= 1000, "page {pages} exceeds the cap");
        if pages == 0 {
            assert_eq!(len, 1000, "the first page must fill the cap");
        }
    })
    .await;
    assert_eq!(seen[0].len(), 1000);
    assert_eq!(seen[1].len(), 1);
    let mut flat: Vec<String> = seen.into_iter().flatten().collect();
    flat.sort();
    let mut expected: Vec<String> = (0..1001).map(|index| format!("m/{index:04}.map")).collect();
    expected.sort();
    assert_eq!(flat, expected, "pages must cover the release exactly once");

    let exact = format!("/api/v1/projects/{project}/releases/exact/sourcemaps");
    let mut exact_keys = Vec::new();
    for index in 0..200 {
        let path = format!("m/{index:04}.map");
        let key = sourcemap_key(&project, "exact", &path).unwrap();
        storage.put(&key, "x".into(), None).await.unwrap();
        exact_keys.push(key);
    }
    let seen = walk(&app, &exact, &token, 100, &mut |pages, len| {
        assert_eq!(len, 100, "page {pages} of an exact multiple must be full");
    })
    .await;
    assert_eq!(
        seen.len(),
        2,
        "200 maps at the default limit take two pages"
    );
    let mut flat: Vec<String> = seen.into_iter().flatten().collect();
    flat.sort();
    let mut expected: Vec<String> = (0..200).map(|index| format!("m/{index:04}.map")).collect();
    expected.sort();
    assert_eq!(flat, expected, "an exactly full final page must not repeat");

    let first = request(
        &app,
        "GET",
        &format!("{base}?limit=1000"),
        &token,
        Body::empty(),
    )
    .await;
    let first_cursor = json_body(first).await["next_cursor"]
        .as_str()
        .unwrap()
        .to_owned();
    let other =
        format!("/api/v1/projects/{project}/releases/r-other/sourcemaps?cursor={first_cursor}");
    assert_eq!(
        request(&app, "GET", &other, &token, Body::empty())
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    let other_project =
        format!("/api/v1/projects/{foreign}/releases/r/sourcemaps?cursor={first_cursor}");
    assert_eq!(
        request(&app, "GET", &other_project, &token, Body::empty())
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        request(
            &app,
            "GET",
            &format!("{base}?limit=1001"),
            &token,
            Body::empty()
        )
        .await
        .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        request(
            &app,
            "GET",
            &format!("{base}?limit=0"),
            &token,
            Body::empty()
        )
        .await
        .status(),
        StatusCode::BAD_REQUEST
    );
    assert_eq!(
        request(
            &app,
            "GET",
            &format!("{base}?cursor=not-a-cursor"),
            &token,
            Body::empty()
        )
        .await
        .status(),
        StatusCode::BAD_REQUEST
    );

    let (member_id, member) =
        self::token(&control, org_id, project_id, turmeric_control::Role::Member).await;
    let (_, viewer) =
        self::token(&control, org_id, project_id, turmeric_control::Role::Viewer).await;
    let later = format!("{base}?limit=1000&cursor={first_cursor}");
    assert_eq!(
        request(&app, "GET", &later, &member, Body::empty())
            .await
            .status(),
        StatusCode::OK
    );
    control
        .revoke_api_token(
            org_id,
            member_id,
            &turmeric_control::Precondition::unconditional(),
            &turmeric_control::Actor::Platform,
        )
        .await
        .unwrap();
    assert_eq!(
        request(&app, "GET", &later, &member, Body::empty())
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        request(&app, "GET", &later, &viewer, Body::empty())
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    let (_, stranger, _, _, _) = self::app(&foreign, None).await;
    assert_eq!(
        request(&app, "GET", &later, &stranger, Body::empty())
            .await
            .status(),
        StatusCode::NOT_FOUND
    );

    for key in keys.into_iter().chain(exact_keys) {
        storage.delete(&key).await.unwrap();
    }
    storage.delete(&foreign_release).await.unwrap();
    storage.delete(&foreign_project).await.unwrap();
}

async fn walk(
    app: &axum::Router,
    base: &str,
    token: &str,
    limit: usize,
    check: &mut dyn FnMut(usize, usize),
) -> Vec<Vec<String>> {
    let mut pages = Vec::new();
    let mut cursor: Option<String> = None;
    loop {
        let mut uri = format!("{base}?limit={limit}");
        if let Some(cursor) = &cursor {
            uri.push_str(&format!("&cursor={cursor}"));
        }
        let response = request(app, "GET", &uri, token, Body::empty()).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = json_body(response).await;
        let maps = body["maps"].as_array().unwrap();
        check(pages.len(), maps.len());
        pages.push(
            maps.iter()
                .map(|entry| {
                    let path = entry["path"].as_str().unwrap();
                    assert!(!path.contains("foreign") && entry["size"] == 1, "{entry}");
                    path.to_owned()
                })
                .collect(),
        );
        assert!(pages.len() <= 4, "listing did not reach the end");
        match body["next_cursor"].as_str() {
            Some(next) => cursor = Some(next.to_owned()),
            None => return pages,
        }
    }
}

async fn token(
    control: &turmeric_control::Control,
    org_id: uuid::Uuid,
    project_id: uuid::Uuid,
    role: turmeric_control::Role,
) -> (uuid::Uuid, String) {
    let created = control
        .create_api_token(
            turmeric_control::NewApiToken {
                org: org_id,
                actor: turmeric_control::Actor::Platform,
                scopes: vec![turmeric_control::Scope::SourcemapsWrite],
                project: Some(project_id),
                min_role: role,
                expires_at: None,
            },
            &turmeric_control::Actor::Platform,
        )
        .await
        .unwrap();
    (created.id, created.plaintext)
}
