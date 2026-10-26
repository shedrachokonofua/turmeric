//! `GET /api/v1/edge/config` against no services: the route authenticates edge
//! credentials and serves the nine contract keys without querying ClickHouse.

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use tower::ServiceExt as _;
use turmeric_api::{AppState, EdgeSettings, router};
use turmeric_token::remote_config;

/// 32 bytes, base64url (unpadded) — canonical base64 of `[1u8; 32]`.
const KEY_B64: &str = "AQECAQECAQECAQECAQECAQECAQECAQECAQECAQECAQE";
const API_TOKEN: &str = "dev-api-token";
const CREDENTIAL: &str = "dev-edge-credential-0001";

fn credentials(kid: &str, key: &[u8]) -> impl Fn(&str) -> Option<Vec<u8>> {
    let kid = kid.to_owned();
    let key = key.to_vec();
    move |got_kid: &str| (got_kid == kid).then(|| key.clone())
}

fn edge() -> EdgeSettings {
    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    EdgeSettings {
        credentials: vec![CREDENTIAL.into()],
        active_kid: "k1".into(),
        active_key: URL_SAFE_NO_PAD.decode(KEY_B64).expect("key decodes"),
        allowed_origins: vec!["http://127.0.0.1:4173".into()],
        token_ttl_secs: 3600,
        max_age_secs: 60,
        consent_mode: "opt_in".into(),
        sdk: Some((
            "/_turmeric/s/3bd458d43f12523f.js".into(),
            "sha384-yfp8axf5jr2lzF3KzR6d7FS/lJiGSe5sa0XhDYZXfBISl0RjEObRVY+8WgzksgpX".into(),
        )),
        remote_config_version: 1,
        remote_config: serde_json::json!({
            "autocapture": true,
            "canvas": false,
            "console": true,
            "errors": true,
            "flush_interval_ms": 3000,
            "frustration": true,
            "mask_all_text": false,
            "navigation": true,
            "network": true,
            "network_bodies": true,
            "profiling": false,
            "replay": true,
            "sample_rate": 1.0,
            "vitals": true,
        }),
        control: None,
    }
}

fn app() -> axum::Router {
    router(AppState {
        project_id: "dev".into(),
        api_token: API_TOKEN.into(),
        clickhouse: clickhouse::Client::default().with_url("http://127.0.0.1:1"),
        edge: edge().into(),
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: None,
        kek_lookup: None,
    })
}

async fn get(
    path: &str,
    authorization: Option<&str>,
) -> (StatusCode, axum::http::HeaderMap, String) {
    let mut request = Request::builder().method("GET").uri(path);
    if let Some(value) = authorization {
        request = request.header(header::AUTHORIZATION, value);
    }
    let response = app()
        .oneshot(request.body(Body::empty()).expect("request"))
        .await
        .expect("router responds");
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        headers,
        String::from_utf8(bytes.to_vec()).expect("utf-8 body"),
    )
}

#[tokio::test]
async fn no_credential_is_a_401_problem() {
    let (status, headers, body) = get("/api/v1/edge/config", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(headers[header::CONTENT_TYPE], "application/problem+json");
    assert!(body.contains("\"status\":401"), "{body}");
}

#[tokio::test]
async fn wrong_credential_is_a_401_problem() {
    let (status, _, body) = get(
        "/api/v1/edge/config",
        Some("Bearer dev-edge-credential-0002"),
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(body.as_bytes()).expect("problem json")["title"],
        "Unauthorized"
    );
}

#[tokio::test]
async fn api_token_is_refused_on_the_edge_route() {
    let (status, _, _) = get("/api/v1/edge/config", Some(&format!("Bearer {API_TOKEN}"))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn valid_credential_serves_the_nine_contract_keys() {
    let (status, headers, body) =
        get("/api/v1/edge/config", Some(&format!("Bearer {CREDENTIAL}"))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    let value: serde_json::Value = serde_json::from_str(&body).expect("json body");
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
            "v"
        ]
    );
    assert_eq!(value["v"], 1);
    assert_eq!(value["project"], "dev");
    assert_eq!(value["signing_key"]["kid"], "k1");
    assert_eq!(value["signing_key"]["key"], KEY_B64);
    assert_eq!(value["token_ttl_secs"], 3600);
    assert_eq!(value["consent"]["mode"], "opt_in");
    assert_eq!(value["max_age_secs"], 60);
}

#[tokio::test]
async fn remote_config_verifies_against_the_returned_key() {
    let (_, _, body) = get("/api/v1/edge/config", Some(&format!("Bearer {CREDENTIAL}"))).await;
    let value: serde_json::Value = serde_json::from_str(&body).expect("json body");
    let doc = value["remote_config"].as_str().expect("tmc1 string");
    let claims = remote_config::verify(doc, &credentials("k1", &edge().active_key), "dev")
        .expect("verifies with the returned key");
    assert_eq!(claims.version, 1);
    assert_eq!(
        claims.config,
        serde_json::json!({
            "autocapture": true,
            "canvas": false,
            "console": true,
            "errors": true,
            "flush_interval_ms": 3000,
            "frustration": true,
            "mask_all_text": false,
            "navigation": true,
            "network": true,
            "network_bodies": true,
            "profiling": false,
            "replay": true,
            "sample_rate": 1.0,
            "vitals": true,
        })
    );
}

#[tokio::test]
async fn sdk_path_and_integrity_are_returned_when_embedded() {
    let (_, _, body) = get("/api/v1/edge/config", Some(&format!("Bearer {CREDENTIAL}"))).await;
    let value: serde_json::Value = serde_json::from_str(&body).expect("json body");
    let sdk = &value["sdk"];
    if sdk.is_null() {
        eprintln!("skipping: binary built without the embedded SDK");
        return;
    }
    assert!(
        sdk["path"]
            .as_str()
            .expect("path")
            .starts_with("/_turmeric/s/")
    );
    assert!(
        sdk["integrity"]
            .as_str()
            .expect("integrity")
            .starts_with("sha384-")
    );
}

#[tokio::test]
async fn edge_credential_is_refused_on_the_events_route() {
    let (status, headers, _) = get("/api/v1/events", Some(&format!("Bearer {CREDENTIAL}"))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(headers[header::CONTENT_TYPE], "application/problem+json");
}

#[tokio::test]
async fn empty_credentials_reject_everything() {
    let state = AppState {
        project_id: "dev".into(),
        api_token: API_TOKEN.into(),
        clickhouse: clickhouse::Client::default().with_url("http://127.0.0.1:1"),
        edge: EdgeSettings {
            credentials: vec![],
            ..EdgeSettings::default()
        }
        .into(),
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: None,
        kek_lookup: None,
    };
    let response = router(state)
        .oneshot(
            Request::builder()
                .uri("/api/v1/edge/config")
                .header(header::AUTHORIZATION, format!("Bearer {CREDENTIAL}"))
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("router responds");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
}
