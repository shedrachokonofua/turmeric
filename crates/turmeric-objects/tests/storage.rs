//! Storage operations against a real S3-compatible endpoint (MinIO in CI and
//! dev, Ceph RGW in production). Each run uses its own project id, so runs
//! stay isolated inside a shared bucket.
//!
//! Without `TURMERIC_S3_ENDPOINT` these print a skip notice and return. With
//! `TURMERIC_REQUIRE_SERVICES=1` they panic instead, so CI cannot pass by
//! skipping. The bucket named by `TURMERIC_S3_BUCKET` must already exist; the
//! CI `.services` template and `deploy/dev/compose.yaml` create it.

use std::time::Duration;

use bytes::Bytes;
use turmeric_objects::{
    Error, KeyKind, PutOutcome, Storage, StorageConfig, asset_key, replay_key, sourcemap_key,
};
use uuid::Uuid;

fn storage() -> Option<Storage> {
    let endpoint = match std::env::var("TURMERIC_S3_ENDPOINT") {
        Ok(endpoint) => endpoint,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_S3_ENDPOINT must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_S3_ENDPOINT not set");
            return None;
        }
    };
    let var = |name: &str| {
        std::env::var(name)
            .unwrap_or_else(|_| panic!("{name} must be set when TURMERIC_S3_ENDPOINT is set"))
    };
    let config = StorageConfig {
        endpoint,
        bucket: var("TURMERIC_S3_BUCKET"),
        region: var("TURMERIC_S3_REGION"),
        path_style: true,
        access_key_id: var("TURMERIC_S3_ACCESS_KEY_ID"),
        secret_access_key: var("TURMERIC_S3_SECRET_ACCESS_KEY"),
    };
    Some(Storage::new(&config).expect("storage configuration"))
}

fn project() -> String {
    format!("test-{}", Uuid::new_v4().simple())
}

#[tokio::test]
async fn put_get_head_list_and_delete_round_trip() {
    let Some(storage) = storage() else { return };
    let project = project();
    let replay = replay_key(&project, "session-1", "0000000001.rrweb").unwrap();
    let asset = asset_key(&project, &"a".repeat(64)).unwrap();
    let sourcemap = sourcemap_key(&project, "1.2.3", "js/app.js.map").unwrap();

    storage
        .put(
            &replay,
            Bytes::from_static(b"replay chunk"),
            Some("application/octet-stream"),
        )
        .await
        .unwrap();
    storage
        .put(&asset, Bytes::from_static(b"body{}"), Some("text/css"))
        .await
        .unwrap();
    storage
        .put(
            &sourcemap,
            Bytes::from_static(b"{}"),
            Some("application/json"),
        )
        .await
        .unwrap();

    assert_eq!(
        storage.get(&replay).await.unwrap(),
        Bytes::from_static(b"replay chunk")
    );
    let meta = storage.head(&replay).await.unwrap();
    assert_eq!(meta.size, b"replay chunk".len() as u64);
    assert!(meta.etag.is_some(), "{meta:?}");

    let replay_prefix = KeyKind::Replay.prefix(&project).unwrap();
    let keys: Vec<String> = storage
        .list(&replay_prefix)
        .await
        .unwrap()
        .into_iter()
        .map(|entry| entry.key)
        .collect();
    assert_eq!(keys, std::slice::from_ref(&replay));

    let assets_prefix = KeyKind::Assets.prefix(&project).unwrap();
    let assets = storage.list(&assets_prefix).await.unwrap();
    assert_eq!(assets.len(), 1);
    assert_eq!(assets[0].key, asset);
    assert_eq!(assets[0].size, 6);

    storage.delete(&replay).await.unwrap();
    assert!(storage.head(&replay).await.unwrap_err().is_not_found());
    assert!(matches!(
        storage.get(&replay).await.unwrap_err(),
        Error::NotFound { .. }
    ));
    storage.delete(&replay).await.unwrap();

    for key in [asset, sourcemap] {
        storage.delete(&key).await.unwrap();
    }
}
#[tokio::test]
async fn list_page_stops_at_the_requested_size_and_continues_once() {
    let Some(storage) = storage() else { return };
    let project = project();
    let mut keys = Vec::new();
    for index in 0..5 {
        let key = sourcemap_key(&project, "1.2.3", &format!("js/{index}.map")).unwrap();
        storage
            .put(&key, Bytes::from_static(b"{}"), None)
            .await
            .unwrap();
        keys.push(key);
    }
    let prefix = format!("sourcemaps/{project}/1.2.3/");
    let first = storage.list_page(&prefix, 2, None).await.unwrap();
    assert_eq!(first.entries.len(), 2);
    let token = first.next_continuation.clone().expect("page continues");
    let second = storage.list_page(&prefix, 2, Some(&token)).await.unwrap();
    assert_eq!(second.entries.len(), 2);
    let third = storage
        .list_page(&prefix, 2, second.next_continuation.as_deref())
        .await
        .unwrap();
    assert_eq!(third.entries.len(), 1);
    assert!(third.next_continuation.is_none());
    let mut seen: Vec<String> = [first, second, third]
        .into_iter()
        .flat_map(|page| page.entries)
        .map(|entry| entry.key)
        .collect();
    seen.sort();
    let mut expected = keys.clone();
    expected.sort();
    assert_eq!(seen, expected);
    assert!(matches!(
        storage.list_page(&prefix, 1001, None).await.unwrap_err(),
        Error::PageSize
    ));
    for key in keys {
        storage.delete(&key).await.unwrap();
    }
}
#[tokio::test]
async fn a_full_final_page_does_not_continue() {
    let Some(storage) = storage() else { return };
    let project = project();
    let mut keys = Vec::new();
    for index in 0..4 {
        let key = sourcemap_key(&project, "1.2.3", &format!("js/{index}.map")).unwrap();
        storage
            .put(&key, Bytes::from_static(b"{}"), None)
            .await
            .unwrap();
        keys.push(key);
    }
    let prefix = format!("sourcemaps/{project}/1.2.3/");
    let first = storage.list_page(&prefix, 2, None).await.unwrap();
    assert_eq!(first.entries.len(), 2);
    let token = first.next_continuation.clone().expect("page continues");
    let second = storage.list_page(&prefix, 2, Some(&token)).await.unwrap();
    assert_eq!(second.entries.len(), 2);
    assert!(
        second.next_continuation.is_none(),
        "an exactly full final page must not restart the listing: {second:?}"
    );
    let mut seen: Vec<String> = [first, second]
        .into_iter()
        .flat_map(|page| page.entries)
        .map(|entry| entry.key)
        .collect();
    seen.sort();
    keys.sort();
    assert_eq!(seen, keys);
    for key in keys {
        storage.delete(&key).await.unwrap();
    }
}

#[tokio::test]
async fn conditional_put_of_an_existing_key_is_a_no_op_success() {
    let Some(storage) = storage() else { return };
    let project = project();
    let key = asset_key(&project, &"b".repeat(64)).unwrap();

    assert_eq!(
        storage
            .put_if_absent(&key, Bytes::from_static(b"first"), Some("text/css"))
            .await
            .unwrap(),
        PutOutcome::Created
    );
    // Exercise immediate reads after early PUT rejection: a server may close
    // without draining the upload, so that connection must not be reused.
    for _ in 0..32 {
        assert_eq!(
            storage
                .put_if_absent(&key, Bytes::from_static(b"second"), Some("text/css"))
                .await
                .unwrap(),
            PutOutcome::AlreadyExists
        );
        assert_eq!(
            storage.get(&key).await.unwrap(),
            Bytes::from_static(b"first")
        );
    }

    storage.delete(&key).await.unwrap();
}

#[tokio::test]
async fn presigned_get_works_until_it_expires() {
    let Some(storage) = storage() else { return };
    let project = project();
    let key = sourcemap_key(&project, "1.2.3", "js/app.js.map").unwrap();
    storage
        .put(&key, Bytes::from_static(b"{}"), Some("application/json"))
        .await
        .unwrap();

    let client = reqwest::Client::new();
    // CI scheduling can delay the first request past a one-second signature
    // window. Keep the positive check wide and test expiry with its own URL.
    let url = storage
        .presigned_get(&key, Duration::from_secs(60))
        .unwrap();
    let response = client.get(url.clone()).send().await.unwrap();
    assert_eq!(response.status(), 200, "{url}");
    assert_eq!(response.bytes().await.unwrap(), Bytes::from_static(b"{}"));

    let expiring = storage.presigned_get(&key, Duration::from_secs(1)).unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let response = client.get(expiring).send().await.unwrap();
    assert_eq!(response.status(), 403);

    assert!(matches!(
        storage.presigned_get(&key, Duration::ZERO),
        Err(Error::Expiry)
    ));

    storage.delete(&key).await.unwrap();
}

#[tokio::test]
async fn configured_bucket_is_reachable_and_a_missing_one_is_not() {
    let Some(storage) = storage() else { return };
    storage.verify_bucket().await.unwrap();

    let missing = StorageConfig {
        bucket: format!("missing-{}", Uuid::new_v4().simple()),
        endpoint: std::env::var("TURMERIC_S3_ENDPOINT").unwrap(),
        region: std::env::var("TURMERIC_S3_REGION").unwrap(),
        path_style: true,
        access_key_id: std::env::var("TURMERIC_S3_ACCESS_KEY_ID").unwrap(),
        secret_access_key: std::env::var("TURMERIC_S3_SECRET_ACCESS_KEY").unwrap(),
    };
    let error = Storage::new(&missing)
        .unwrap()
        .verify_bucket()
        .await
        .unwrap_err();
    assert!(error.is_not_found(), "{error:?}");
}
