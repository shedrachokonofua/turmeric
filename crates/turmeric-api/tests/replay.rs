//! Replay routes against real MinIO and ClickHouse.
use std::sync::Arc;
use axum::{body::{Body, to_bytes}, http::{Request, StatusCode, header}};
use bytes::Bytes;
use serde_json::{Value, json};
use tower::ServiceExt;
use turmeric_api::{AppState, EdgeSettings, router};
use turmeric_objects::{Storage, StorageConfig};
use turmeric_protocol::{replay_assets, replay_crypto::Kek, replay_index::{IngestedReplayIndex, ReplayChunk}};
use turmeric_store::replay::{self, SessionKey};
use uuid::Uuid;

fn env(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => panic!("missing {name}"),
        Err(_) => None,
    }
}
async fn request(app: &axum::Router, method: &str, path: &str, token: &str) -> axum::response::Response {
    app.clone().oneshot(Request::builder().method(method).uri(path)
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty()).unwrap()).await.unwrap()
}

#[tokio::test]
async fn replay_restores_chunks_authorizes_assets_and_fails_closed() {
    let (Some(endpoint), Some(url)) = (env("TURMERIC_S3_ENDPOINT"), env("TURMERIC_CLICKHOUSE_URL")) else { return; };
    let storage = Storage::new(&StorageConfig {
        endpoint, bucket: env("TURMERIC_S3_BUCKET").unwrap_or("turmeric-ci".into()),
        region: env("TURMERIC_S3_REGION").unwrap_or("us-east-1".into()), path_style: true,
        access_key_id: env("TURMERIC_S3_ACCESS_KEY_ID").unwrap_or("minio".into()),
        secret_access_key: env("TURMERIC_S3_SECRET_ACCESS_KEY").unwrap_or("minio-secret".into()),
    }).unwrap();
    let client = turmeric_store::client(&url, "default", "");
    turmeric_store::migrate(&client).await.unwrap();
    let project = format!("read-{}", Uuid::new_v4().simple());
    let session = "session";
    let lookup: replay::KekLookup = Arc::new(|kid| (kid == "k1").then_some([9;32]));
    let SessionKey::Open { dek, key_ref } = replay::open_session(&storage, &project, session,
        &Kek { kid: "k1".into(), key: [9;32] }, &lookup).await.unwrap() else { panic!("shredded"); };
    let now = chrono::Utc::now();
    let mut expected = Vec::new();
    let mut records = Vec::new();
    let mut asset_key = String::new();
    // Cross a page boundary; the two distinct asset-bearing events must retain order.
    for seq in 0..66 {
        let events = if seq == 0 || seq == 65 { json!([{"type":2,"data":{
            "_cssText":"@font-face{src:url('data:font/woff;base64,AQIDBA==')}",
            "textContent":"[REDACTED:email]", "seq":seq
        }}]) } else { json!([]) };
        expected.extend(events.as_array().unwrap().iter().cloned());
        let deduped = replay_assets::dedupe(&project, &events, 1);
        for (key, asset) in &deduped.assets {
            storage.put(key, Bytes::from(asset.bytes.clone()), None).await.unwrap();
            asset_key = key.clone();
        }
        let key = replay::chunk_key(&project, session, seq, "chunk").unwrap();
        let sealed = replay::seal_chunk(&dek, &key, &serde_json::to_vec(&deduped.events).unwrap()).unwrap();
        storage.put(&key, Bytes::from(sealed.clone()), None).await.unwrap();
        records.push(ReplayChunk { session_id: session.into(), seq, object_key:key,
            first_ts:now, last_ts:now, bytes:sealed.len() as u64, raw_bytes:0,
            asset_refs:deduped.assets.keys().cloned().collect(), key_ref:key_ref.clone(), received_at:now });
    }
    turmeric_store::capture::insert_replay(&client, &IngestedReplayIndex { project_id:project.clone(), records:records.clone() }, &project, 365).await.unwrap();
    let app = router(AppState { project_id:project.clone().into(), api_token:"mine".into(), clickhouse:client,
        edge:EdgeSettings::default().into(), metrics:turmeric_telemetry::Metrics::in_memory(), objects:Some(storage.clone()), kek_lookup:Some(lookup) });
    let path = format!("/api/v1/projects/{project}/sessions/{session}/replay");
    let response = request(&app,"GET",&path,"mine").await;
    assert_eq!(response.status(),StatusCode::OK);
    let body = to_bytes(response.into_body(),usize::MAX).await.unwrap();
    let actual: Vec<Value> = std::str::from_utf8(&body).unwrap().lines().map(|line| serde_json::from_str(line).unwrap()).collect();
    assert_eq!(serde_json::to_vec(&actual).unwrap(),serde_json::to_vec(&expected).unwrap());
    assert_eq!(request(&app,"GET",&path,"foreign").await.status(),StatusCode::UNAUTHORIZED);
    let hash = asset_key.rsplit('/').next().unwrap();
    assert_eq!(request(&app,"GET",&format!("{path}/assets/{hash}"),"mine").await.status(),StatusCode::OK);
    let unused = "f".repeat(64);
    storage.put(&format!("assets/{project}/{unused}"),Bytes::from_static(b"unreferenced"),None).await.unwrap();
    assert_eq!(request(&app,"GET",&format!("{path}/assets/{unused}"),"mine").await.status(),StatusCode::NOT_FOUND);
    // A later indexed object disappearing must be a body error, not normal EOF.
    storage.delete(&records[65].object_key).await.unwrap();
    let response = request(&app,"GET",&path,"mine").await;
    assert_eq!(response.status(),StatusCode::OK);
    assert!(to_bytes(response.into_body(),usize::MAX).await.is_err());
    for _ in 0..2 { assert_eq!(request(&app,"DELETE",&path,"mine").await.status(),StatusCode::NO_CONTENT); }
    let response = request(&app,"GET",&path,"mine").await;
    assert_eq!(response.status(),StatusCode::NOT_FOUND);
    assert_eq!(response.headers()[header::CONTENT_TYPE],"application/problem+json");
    assert_eq!(request(&app,"GET",&format!("{path}/assets/{hash}"),"mine").await.status(),StatusCode::NOT_FOUND);
}
