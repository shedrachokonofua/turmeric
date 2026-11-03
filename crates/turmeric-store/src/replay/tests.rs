use super::*;
use std::sync::Arc;
use std::collections::BTreeMap;
use tokio::sync::Barrier;
use turmeric_objects::StorageConfig;
use turmeric_protocol::replay::seal_chunk;
use turmeric_protocol::replay_assets::{dedupe, reinline};
use uuid::Uuid;

fn storage() -> Option<Storage> {
    let endpoint = match std::env::var("TURMERIC_S3_ENDPOINT") {
        Ok(endpoint) => endpoint,
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_S3_ENDPOINT required")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_S3_ENDPOINT not set");
            return None;
        }
    };
    let var = |name| std::env::var(name).unwrap_or_else(|_| panic!("{name} required"));
    Some(
        Storage::new(&StorageConfig {
            endpoint,
            bucket: var("TURMERIC_S3_BUCKET"),
            region: var("TURMERIC_S3_REGION"),
            path_style: true,
            access_key_id: var("TURMERIC_S3_ACCESS_KEY_ID"),
            secret_access_key: var("TURMERIC_S3_SECRET_ACCESS_KEY"),
        })
        .unwrap(),
    )
}

fn kek() -> Kek {
    Kek {
        kid: "k1".into(),
        key: [9; DEK_LEN],
    }
}
fn lookup() -> KekLookup {
    Arc::new(|kid| (kid == "k1").then_some([9; DEK_LEN]))
}

fn project() -> String {
    format!("test-{}", Uuid::new_v4().simple())
}

#[tokio::test]
async fn minio_first_chunks_share_one_dek_and_assets_round_trip() {
    let Some(storage) = storage() else { return };
    let project = project();
    let barrier = Barrier::new(2);
    let active = kek();
    let lookup = lookup();
    let checkpoint = |stage| {
        let barrier = &barrier;
        async move {
            if stage == 0 {
                barrier.wait().await;
            }
        }
    };
    // Both callers have observed a missing wrap before either may create it.
    let (a, b) = tokio::join!(
        open_session_inner(&storage, &project, "session", &active, &lookup, &checkpoint),
        open_session_inner(&storage, &project, "session", &active, &lookup, &checkpoint)
    );
    let (SessionKey::Open { dek: a, key_ref }, SessionKey::Open { dek: b, .. }) =
        (a.unwrap(), b.unwrap())
    else {
        panic!("new session shredded")
    };
    assert_eq!(a, b);
    assert_eq!(
        replay_crypto::unwrap_dek(&storage.get(&key_ref).await.unwrap(), &*lookup).unwrap(),
        a
    );

    let events = serde_json::json!([{
        "_cssText": "@font-face{src:url(data:font/woff2;base64,AAECAw==)}",
        "src": "data:image/svg+xml;charset=UTF-8,%3csvg%3E+%3C/svg%3e"
    }]);
    let out = dedupe(&project, &events, 1);
    for asset in out.assets.values() {
        assert_eq!(
            storage
                .put_if_absent(&asset.key, Bytes::from(asset.bytes.clone()), None)
                .await
                .unwrap(),
            PutOutcome::Created
        );
        assert_eq!(
            storage
                .put_if_absent(&asset.key, Bytes::from(asset.bytes.clone()), None)
                .await
                .unwrap(),
            PutOutcome::AlreadyExists
        );
    }
    let object = chunk_key(&project, "session", 0, "chunk").unwrap();
    let plaintext = serde_json::to_vec(&out.events).unwrap();
    let sealed = seal_chunk(&a, &object, &plaintext).unwrap();
    assert!(open_chunk(&a, "another-object", &sealed).is_err());
    let mut tampered = sealed.clone();
    *tampered.last_mut().unwrap() ^= 1;
    assert!(open_chunk(&a, &object, &tampered).is_err());
    storage
        .put(&object, Bytes::from(sealed), None)
        .await
        .unwrap();
    let loaded = load_chunk(
        &storage,
        &project,
        "session",
        &chunk_name(0, "chunk"),
        &lookup,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(loaded, plaintext);
    let mut restored = serde_json::from_slice(&loaded).unwrap();
    let mut blobs = BTreeMap::new();
    for key in out.assets.keys() {
        blobs.insert(key.clone(), storage.get(key).await.unwrap().to_vec());
    }
    reinline(&mut restored, &|key| blobs.get(key).cloned());
    assert_eq!(restored, events);

    shred_session(&storage, &project, "session").await.unwrap();
    assert!(
        load_chunk(
            &storage,
            &project,
            "session",
            &chunk_name(0, "chunk"),
            &lookup
        )
        .await
        .is_err()
    );
    assert_eq!(
        open_session(&storage, &project, "session", &active, &lookup)
            .await
            .unwrap(),
        SessionKey::Shredded
    );
    assert!(storage.get(&key_ref).await.unwrap_err().is_not_found());
    storage.delete(&object).await.unwrap();
    for key in blobs.keys() {
        storage.delete(key).await.unwrap();
    }
    storage
        .delete(&keys::replay_key(&project, "session", SHREDDED_SEGMENT).unwrap())
        .await
        .unwrap();
}

#[tokio::test]
async fn minio_shred_wins_before_create_after_create_and_after_existing_read() {
    let Some(storage) = storage() else { return };
    let project = project();
    let active = kek();
    let lookup = lookup();
    for (session, stop, existing) in [
        ("before-create", 0, false),
        ("after-create", 1, false),
        ("existing-read", 0, true),
    ] {
        if existing {
            open_session(&storage, &project, session, &active, &lookup)
                .await
                .unwrap();
        }
        let reached = Barrier::new(2);
        let resume = Barrier::new(2);
        let checkpoint = |stage| {
            let reached = &reached;
            let resume = &resume;
            async move {
                if stage == stop {
                    reached.wait().await;
                    resume.wait().await;
                }
            }
        };
        let upload = open_session_inner(&storage, &project, session, &active, &lookup, checkpoint);
        let shred = async {
            reached.wait().await;
            shred_session(&storage, &project, session).await.unwrap();
            resume.wait().await;
        };
        let (result, ()) = tokio::join!(upload, shred);
        assert_eq!(result.unwrap(), SessionKey::Shredded);
        // Repeated erasure and a fresh caller (not a cached state) cannot mint
        // another DEK, even after the racing uploader has completed.
        shred_session(&storage, &project, session).await.unwrap();
        assert_eq!(
            open_session(&storage, &project, session, &active, &lookup)
                .await
                .unwrap(),
            SessionKey::Shredded
        );
        let key = keys::replay_key(&project, session, KEY_SEGMENT).unwrap();
        assert!(storage.get(&key).await.unwrap_err().is_not_found());
        let marker = keys::replay_key(&project, session, SHREDDED_SEGMENT).unwrap();
        assert_eq!(storage.get(&marker).await.unwrap(), b"shredded".as_slice());
        storage.delete(&marker).await.unwrap();
    }
}
