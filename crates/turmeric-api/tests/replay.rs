//! The replay read path against real ClickHouse and MinIO. Each test uses its
//! own project id. Without storage configuration these return with a skip
//! notice; `TURMERIC_REQUIRE_SERVICES=1` makes a missing service fatal.

#[path = "support.rs"]
mod support;
use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use bytes::Bytes;
use chrono::Utc;
use serde_json::{Value, json};
use tower::ServiceExt as _;
use turmeric_api::router;
use turmeric_objects::replay;
use turmeric_objects::{Storage, StorageConfig};
use turmeric_protocol::replay::{KekLookup, SessionKey, seal_chunk};
use turmeric_protocol::replay_assets;
use turmeric_protocol::replay_crypto::Kek;
use turmeric_protocol::replay_index::{IngestedReplayIndex, ReplayChunk};
use uuid::Uuid;

const KEK: [u8; 32] = [9; 32];

fn service(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("{name} must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => None,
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

async fn request(
    app: &axum::Router,
    method: &str,
    path: &str,
    token: &str,
) -> axum::response::Response {
    app.clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response")
}

/// Stores one sealed chunk and returns its index row.
async fn put_chunk(
    storage: &Storage,
    project: &str,
    session: &str,
    seq: u64,
    dek: &[u8; 32],
    key_ref: &str,
    events: &Value,
) -> ReplayChunk {
    let deduped = replay_assets::dedupe(project, events, 1);
    for (key, asset) in &deduped.assets {
        storage
            .put(key, Bytes::from(asset.bytes.clone()), None)
            .await
            .expect("stores an asset");
    }
    let key = replay::chunk_key(project, session, seq, "chunk").expect("chunk key");
    let plaintext = serde_json::to_vec(&deduped.events).expect("chunk JSON");
    let sealed = seal_chunk(dek, &key, &plaintext).expect("seals the chunk");
    storage
        .put(&key, Bytes::from(sealed.clone()), None)
        .await
        .expect("stores the chunk");
    ReplayChunk {
        session_id: session.into(),
        distinct_id: String::new(),
        seq,
        object_key: key,
        first_ts: Utc::now(),
        last_ts: Utc::now(),
        bytes: sealed.len() as u64,
        bytes_stored: sealed.len() as u64,
        raw_bytes: 0,
        asset_refs: deduped.assets.keys().cloned().collect(),
        key_ref: key_ref.into(),
        received_at: Utc::now(),
    }
}

#[tokio::test]
async fn replay_restores_chunks_authorizes_assets_and_fails_closed() {
    let (Some(endpoint), Some(url)) = (
        service("TURMERIC_S3_ENDPOINT"),
        service("TURMERIC_CLICKHOUSE_URL"),
    ) else {
        eprintln!("skipping: object storage is not configured");
        return;
    };
    let storage = storage(endpoint);
    let client = turmeric_store::client(&url, "default", "");
    let control = support::control().await.expect("database configured");
    turmeric_store::migrate(&client, &control)
        .await
        .expect("migrates the schema");
    let project = format!("read-{}", Uuid::new_v4().simple());
    let lookup: KekLookup = Arc::new(|kid: &str| (kid == "rk1").then_some(KEK));
    let kek = Kek {
        kid: "rk1".into(),
        key: KEK,
    };

    let session = "session";
    let SessionKey::Open { dek, key_ref } =
        replay::open_session(&storage, &project, session, &kek, &lookup)
            .await
            .expect("opens the session")
    else {
        panic!("a new session is open");
    };
    let mut records = Vec::new();
    let mut expected = Vec::new();
    let mut asset = None;
    // Cross a page boundary; the two asset-bearing events must stay in order.
    for seq in 0..66 {
        let events = if seq == 0 || seq == 65 {
            json!([{"type": 2, "data": {
                "_cssText": "@font-face{src:url('data:font/woff;base64,AQIDBA==')}",
                "textContent": "[REDACTED:email]",
                "seq": seq
            }}])
        } else {
            json!([])
        };
        expected.extend(
            events
                .as_array()
                .expect("array")
                .iter()
                .map(|event| serde_json::to_string(event).expect("event JSON")),
        );
        records.push(put_chunk(&storage, &project, session, seq, &dek, &key_ref, &events).await);
        if let Some(first) = replay_assets::dedupe(&project, &events, 1)
            .assets
            .into_iter()
            .next()
        {
            asset = Some(first);
        }
    }
    let last_main = records.last().expect("a main chunk").object_key.clone();

    // A sparse sequence must cost the API one gap row, not 10^12 iterations.
    let sparse = "sparse";
    let SessionKey::Open {
        dek: sparse_dek,
        key_ref: sparse_ref,
    } = replay::open_session(&storage, &project, sparse, &kek, &lookup)
        .await
        .expect("opens the sparse session")
    else {
        panic!("a new session is open");
    };
    for seq in [3u64, 1_000_000_000_000] {
        let events = json!([{"type": 2, "data": {"seq": seq}}]);
        records.push(
            put_chunk(
                &storage,
                &project,
                sparse,
                seq,
                &sparse_dek,
                &sparse_ref,
                &events,
            )
            .await,
        );
    }
    // More gap runs than the header cap: preparation must stay bounded.
    let many = "many";
    let SessionKey::Open {
        dek: many_dek,
        key_ref: many_ref,
    } = replay::open_session(&storage, &project, many, &kek, &lookup)
        .await
        .expect("opens the many-gap session")
    else {
        panic!("a new session is open");
    };
    for seq in (0u64..=258).step_by(2) {
        let events = json!([{"type": 2, "data": {"seq": seq}}]);
        records.push(put_chunk(&storage, &project, many, seq, &many_dek, &many_ref, &events).await);
    }
    let broken = "broken-assets";
    let SessionKey::Open {
        dek: broken_dek,
        key_ref: broken_ref,
    } = replay::open_session(&storage, &project, broken, &kek, &lookup)
        .await
        .expect("opens the asset failure session")
    else {
        panic!("a new session is open");
    };
    let mut required_assets = Vec::new();
    for color in ["red", "blue"] {
        let events = json!([{"type": 2, "data": {
            "_cssText": format!("body {{ color: {color}; }}")
        }}]);
        let extracted = replay_assets::dedupe(&project, &events, 1);
        required_assets.push(extracted.assets.into_iter().next().expect("stylesheet"));
        records.push(
            put_chunk(
                &storage,
                &project,
                broken,
                (required_assets.len() - 1) as u64,
                &broken_dek,
                &broken_ref,
                &events,
            )
            .await,
        );
    }
    turmeric_store::capture::insert_replay(
        &client,
        &IngestedReplayIndex {
            project_id: project.clone(),
            records,
        },
        &project,
        365,
    )
    .await
    .expect("inserts the replay index");

    let (mut state, token, _) =
        support::project_state(&project, client, Some(storage.clone()), Some(lookup))
            .await
            .expect("database configured");
    state.readers = support::readers(&[&project]).await;
    let app = router(state);
    let path = format!("/api/v1/projects/{project}/sessions/{session}/replay");

    let response = request(&app, "GET", &path, &token).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/x-ndjson"
    );
    assert!(!response.headers().contains_key("x-replay-gaps"));
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let actual: Vec<String> = std::str::from_utf8(&body)
        .expect("UTF-8")
        .lines()
        .map(str::to_owned)
        .collect();
    assert_eq!(actual, expected);

    let sparse_path = format!("/api/v1/projects/{project}/sessions/{sparse}/replay");
    let response = request(&app, "GET", &sparse_path, &token).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-replay-gaps"], "0-2,4-999999999999");
    assert!(!response.headers().contains_key("x-replay-gaps-truncated"));
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    assert_eq!(body.iter().filter(|byte| **byte == b'\n').count(), 2);

    // A hole after every chunk cannot grow the header past its cap.
    let many_path = format!("/api/v1/projects/{project}/sessions/{many}/replay");
    let response = request(&app, "GET", &many_path, &token).await;
    assert_eq!(response.status(), StatusCode::OK);
    let capped_gaps = (1u64..=127)
        .step_by(2)
        .map(|seq| seq.to_string())
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(response.headers()["x-replay-gaps"], capped_gaps.as_str());
    assert_eq!(response.headers()["x-replay-gaps-truncated"], "true");
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    assert_eq!(body.iter().filter(|byte| **byte == b'\n').count(), 130);

    // A token for another project, and a path outside this token's pin, are
    // refused. Under control a pinned or cross-org mismatch is 404 (spec §11).
    assert_eq!(
        request(&app, "GET", &path, "foreign").await.status(),
        StatusCode::UNAUTHORIZED
    );
    let foreign_path = format!("/api/v1/projects/other/sessions/{session}/replay");
    assert_eq!(
        request(&app, "GET", &foreign_path, &token).await.status(),
        StatusCode::NOT_FOUND
    );

    // An asset the session referenced is served; any other hash is not.
    let (asset_key, asset_bytes) = asset.expect("the CSS font asset");
    let hash = asset_key.rsplit('/').next().expect("asset hash");
    let response = request(&app, "GET", &format!("{path}/assets/{hash}"), &token).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("asset"),
        asset_bytes.bytes
    );
    let unused = "f".repeat(64);
    storage
        .put(
            &format!("assets/{project}/{unused}"),
            Bytes::from_static(b"unreferenced"),
            None,
        )
        .await
        .expect("stores an unreferenced object");
    assert_eq!(
        request(&app, "GET", &format!("{path}/assets/{unused}"), &token)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );

    // Required assets must never be returned as unresolved internal references.
    let broken_path = format!("/api/v1/projects/{project}/sessions/{broken}/replay");
    let (first_asset, first_bytes) = &required_assets[0];
    storage
        .delete(first_asset)
        .await
        .expect("deletes first asset");
    let response = request(&app, "GET", &broken_path, &token).await;
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/problem+json"
    );
    storage
        .put(first_asset, Bytes::from(first_bytes.bytes.clone()), None)
        .await
        .expect("restores first asset");
    storage
        .delete(&required_assets[1].0)
        .await
        .expect("deletes later asset");
    let response = request(&app, "GET", &broken_path, &token).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(to_bytes(response.into_body(), usize::MAX).await.is_err());

    // A later indexed object disappearing must be a body error, not normal EOF.
    storage
        .delete(&last_main)
        .await
        .expect("deletes the last main chunk");
    let response = request(&app, "GET", &path, &token).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(to_bytes(response.into_body(), usize::MAX).await.is_err());

    // Shredding is idempotent and closes both the stream and its assets.
    for _ in 0..2 {
        assert_eq!(
            request(&app, "DELETE", &path, &token).await.status(),
            StatusCode::NO_CONTENT
        );
    }
    let response = request(&app, "GET", &path, &token).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "application/problem+json"
    );
    assert_eq!(
        request(&app, "GET", &format!("{path}/assets/{hash}"), &token)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
}

/// A NATS server that completes the handshake and then closes the
/// connection. The client spends the rest of the test reconnecting, which is
/// what the API sees while NATS is down: `publish` queues, and a `flush`
/// waits for a reconnect that never comes.
fn vanishing_nats() -> String {
    use std::io::{Read as _, Write as _};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("nats://{}", listener.local_addr().unwrap());
    let _server = std::thread::spawn(move || {
        let Ok((mut socket, _)) = listener.accept() else {
            return;
        };
        socket
            .write_all(
                b"INFO {\"server_id\":\"fake\",\"server_name\":\"fake\",\"version\":\"2.10.0\",\
                 \"proto\":1,\"host\":\"127.0.0.1\",\"port\":1,\"headers\":false,\
                 \"max_payload\":1048576,\"jetstream\":false,\"client_id\":1,\
                 \"client_ip\":\"127.0.0.1\"}\r\n",
            )
            .expect("info");
        let mut buf = [0u8; 4096];
        loop {
            let n = match socket.read(&mut buf) {
                Ok(0) | Err(_) => return,
                Ok(n) => n,
            };
            // Complete the handshake, then drop the socket: the client is
            // disconnected from here on.
            if String::from_utf8_lossy(&buf[..n]).contains("PING") {
                let _ = socket.write_all(b"PONG\r\n");
                return;
            }
        }
    });
    url
}

/// `DELETE …/replay` against a disconnected NATS: the tombstone and key
/// delete still commit, the audit row is committed before the publish, and
/// the bounded notice returns instead of hanging the route.
#[tokio::test]
async fn shred_commits_and_returns_bounded_when_nats_never_answers() {
    let (Some(endpoint), Some(database)) = (
        service("TURMERIC_S3_ENDPOINT"),
        service("TURMERIC_DATABASE_URL"),
    ) else {
        eprintln!("skipping: object storage is not configured");
        return;
    };
    let nats = async_nats::connect(&vanishing_nats())
        .await
        .expect("connect");
    // Wait until the client noticed the server closed: a flush on a live
    // connection completes at once, on a disconnected one it never does.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let probe = tokio::time::timeout(std::time::Duration::from_millis(250), nats.flush()).await;
        if probe.is_err() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the client stayed connected"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    let project = format!("wedge-{}", Uuid::new_v4().simple());
    let Some((mut state, token, project_id)) = support::project_state(
        &project,
        turmeric_store::client("http://127.0.0.1:1", "default", ""),
        Some(storage(endpoint)),
        None,
    )
    .await
    else {
        return;
    };
    state.nats = Some(nats);
    let app = router(state);
    let started = std::time::Instant::now();
    let response = request(
        &app,
        "DELETE",
        &format!("/api/v1/projects/{project}/sessions/wedged/replay"),
        &token,
    )
    .await;
    let elapsed = started.elapsed();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    // The flush hung and the notice bound cut it: not faster than the bound
    // (that would mean the flush never hung), not unbounded either.
    assert!(
        elapsed.as_secs_f64() >= 2.0,
        "returned in {elapsed:?} without a hung flush"
    );
    assert!(
        elapsed < std::time::Duration::from_secs(10),
        "hung for {elapsed:?}"
    );
    // The audit row committed although the notice never went out.
    let pool = sqlx::PgPool::connect(&database).await.expect("pool");
    let rows: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit_log WHERE project_id = $1 AND action = 'replay.shred'",
    )
    .bind(project_id)
    .fetch_one(&pool)
    .await
    .expect("audit rows");
    assert_eq!(rows, 1);
}
