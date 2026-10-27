//! Authenticated object lifecycle against real MinIO; no ClickHouse required.

#[path = "support.rs"]
mod support;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use serde_json::{Value, json};
use tower::ServiceExt as _;
use turmeric_api::{router, sourcemaps::MAX_MAP_BYTES};
use turmeric_objects::{Storage, StorageConfig, sourcemap_key};

async fn app(project: &str, objects: Option<Storage>) -> (axum::Router, String) {
    let (state, token, _) =
        support::project_state(project, clickhouse::Client::default(), objects, None)
            .await
            .expect("database configured");
    (router(state), token)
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
    let (app, token) = app(&project, None).await;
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
    let (app, token) = app(&project, Some(storage.clone())).await;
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
            json!([{"path":"assets/app.js.map", "size":body.len()}])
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
        json!([])
    );
    assert_eq!(
        storage.get(&foreign_key).await.unwrap().as_ref(),
        b"foreign"
    );
    storage.delete(&foreign_key).await.unwrap();
}
