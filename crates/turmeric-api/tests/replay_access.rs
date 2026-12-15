//! Restricted replay and asset reads against real Postgres, ClickHouse and
//! object storage (spec §10, §11, `spec/replay.md` "Read path").
//!
//! One project holds three sessions: every event permitted, every event
//! excluded, and a mixed session with one of each. A second project holds a
//! session of its own. The restricted member, the assigned owner and the
//! assigned service account stream the permitted session and its asset; the
//! other three sessions, a guessed asset hash and the foreign project stay
//! closed. A policy change observed at a page boundary stops the rest of the
//! stream, and a fresh request uses the new authority.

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
use turmeric_chaccess::{ReaderFactory, ReaderManifest};
use turmeric_control::{
    Actor, Control, NewApiToken, NewProject, Project, ProjectSettings, Role, Scope,
};
use turmeric_objects::replay;
use turmeric_objects::{Storage, StorageConfig};
use turmeric_protocol::replay::{KekLookup, SessionKey, seal_chunk};
use turmeric_protocol::replay_crypto::Kek;
use turmeric_protocol::replay_index::{IngestedReplayIndex, ReplayChunk};
use turmeric_query::AccessSubject;
use uuid::Uuid;

const KEK_BYTES: [u8; 32] = [9; 32];
const PAGE: u64 = 64;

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

fn policy(predicates: Value) -> Value {
    json!({
        "version": 1,
        "hidden_columns": [],
        "hidden_keys": [],
        "data_view": predicates,
    })
}

fn event_is(key: &str, value: &str) -> Value {
    event_in(key, &[value])
}

/// One `is` predicate over several values. A different value set is a
/// different restriction, so a different surface, that can still admit
/// exactly the same rows.
fn event_in(key: &str, values: &[&str]) -> Value {
    json!({
        "source": "event",
        "key": key,
        "operator": "is",
        "values": values
            .iter()
            .map(|value| json!({"type": "string", "value": value}))
            .collect::<Vec<_>>()
    })
}

struct World {
    control: Control,
    admin: clickhouse::Client,
    url: String,
    org: Uuid,
    project: Project,
    other: Project,
    member: Uuid,
    owner: Uuid,
    service: Uuid,
    member_token: String,
    owner_token: String,
    service_token: String,
    platform_token: String,
}

async fn world(ch: &str, other_ch: &str) -> World {
    let control = support::control().await.expect("database configured");
    let url = std::env::var("TURMERIC_CLICKHOUSE_URL").expect("clickhouse");
    let admin = turmeric_store::client(&url, "default", "");
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("schema");
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("org-{suffix}"), "Replay access", &Actor::Platform)
        .await
        .expect("org")
        .id;
    let project = control
        .create_project(
            NewProject {
                org_id: org,
                slug: format!("a-{}", &suffix[..12]),
                name: "A".into(),
                ch_project_id: ch.into(),
                origins: vec!["https://a.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .expect("project")
        .project;
    let other = control
        .create_project(
            NewProject {
                org_id: org,
                slug: format!("b-{}", &suffix[..12]),
                name: "B".into(),
                ch_project_id: other_ch.into(),
                origins: vec!["https://b.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .expect("other project")
        .project;
    let member = control
        .add_member(
            org,
            &format!("member-{suffix}"),
            "member@a.test",
            Role::Member,
            &Actor::Platform,
        )
        .await
        .expect("member")
        .id;
    let owner = control
        .add_member(
            org,
            &format!("owner-{suffix}"),
            "owner@a.test",
            Role::Owner,
            &Actor::Platform,
        )
        .await
        .expect("owner")
        .id;
    let service = control
        .create_service_account(org, "reader", &Actor::Platform)
        .await
        .expect("service account")
        .id;
    let issue = |actor: Actor| {
        let control = control.clone();
        async move {
            control
                .create_api_token(
                    NewApiToken {
                        org,
                        actor,
                        scopes: vec![
                            Scope::ReplayRead,
                            Scope::ReplayShred,
                            Scope::EventsRead,
                            Scope::ProjectsRead,
                        ],
                        project: Some(project.id),
                        min_role: Role::Owner,
                        expires_at: None,
                    },
                    &Actor::Platform,
                )
                .await
                .expect("token")
        }
    };
    let member_created = issue(Actor::Member(member)).await;
    let member_token = member_created.plaintext.clone();
    let owner_token = issue(Actor::Member(owner)).await.plaintext;
    let service_token = issue(Actor::ServiceAccount(service)).await.plaintext;
    let platform_token = control
        .create_api_token(
            NewApiToken {
                org,
                actor: Actor::Platform,
                scopes: vec![Scope::ReplayRead],
                project: Some(project.id),
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("platform token")
        .plaintext;
    World {
        control,
        admin,
        url,
        org,
        project,
        other,
        member,
        owner,
        service,
        member_token,
        owner_token,
        service_token,
        platform_token,
    }
}

async fn publish(world: &World, restrictions: Value) -> ReaderFactory {
    for subject in [
        AccessSubject::Member(world.member),
        AccessSubject::Member(world.owner),
        AccessSubject::ServiceAccount(world.service),
    ] {
        let created = world
            .control
            .create_access_policy(world.project.id, restrictions.clone(), &Actor::Platform)
            .await
            .expect("policy");
        world
            .control
            .assign_access_policy(world.project.id, subject, created.id, &Actor::Platform)
            .await
            .expect("assignment");
    }
    mount(world).await
}

async fn mount(world: &World) -> ReaderFactory {
    let _guard = support::PROVISION.lock().await;
    let mut manifest = ReaderManifest::empty();
    for project in [&world.project, &world.other] {
        let credentials = turmeric_chaccess::ensure_project(&world.admin, project)
            .await
            .expect("project reader");
        manifest
            .set_project(&project.ch_project_id, &credentials.password)
            .expect("project credential");
    }
    let mut published: std::collections::BTreeMap<String, String> =
        std::collections::BTreeMap::new();
    for token in [
        &world.member_token,
        &world.owner_token,
        &world.service_token,
    ] {
        let principal = world
            .control
            .authenticate(token)
            .await
            .expect("authenticate");
        let access = world
            .control
            .resolve_effective_access(&principal, world.project.id)
            .await
            .expect("access");
        if access.is_unrestricted() {
            continue;
        }
        let created = turmeric_chaccess::ensure_restricted(&world.admin, &world.project, &access)
            .await
            .expect("restricted surface");
        let descriptor =
            turmeric_chaccess::restricted_descriptor(&world.admin, &world.project, &access)
                .await
                .expect("descriptor")
                .expect("the surface is ready");
        let password = match created {
            Some(credentials) => {
                published.insert(descriptor.user.clone(), credentials.password.clone());
                credentials.password
            }
            None => published
                .get(&descriptor.user)
                .expect("an existing surface was provisioned by this mount")
                .clone(),
        };
        manifest
            .set_restricted(&descriptor, &password)
            .expect("restricted credential");
    }
    ReaderFactory::new(world.url.clone(), manifest)
}

struct ChunkSpec<'a> {
    project: &'a str,
    session: &'a str,
    seq: u64,
    dek: &'a [u8; 32],
    key_ref: &'a str,
    events: &'a Value,
    assets: &'a [String],
}

async fn put_chunk(storage: &Storage, spec: ChunkSpec<'_>) -> ReplayChunk {
    let ChunkSpec {
        project,
        session,
        seq,
        dek,
        key_ref,
        events,
        assets,
    } = spec;
    let key = replay::chunk_key(project, session, seq, "chunk").expect("chunk key");
    let plaintext = serde_json::to_vec(events).expect("chunk JSON");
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
        asset_refs: assets.to_vec(),
        key_ref: key_ref.into(),
        received_at: Utc::now(),
    }
}

async fn open(
    storage: &Storage,
    project: &str,
    session: &str,
    lookup: &KekLookup,
) -> (Vec<u8>, String) {
    let kek = Kek {
        kid: "rk1".into(),
        key: KEK_BYTES,
    };
    let SessionKey::Open { dek, key_ref } =
        replay::open_session(storage, project, session, &kek, lookup)
            .await
            .expect("opens the session")
    else {
        panic!("a new session is open");
    };
    (dek.to_vec(), key_ref)
}

fn event(session: &str, seq: u64, env: &str) -> Value {
    json!([{
        "type": 2,
        "data": {"session": session, "seq": seq, "env": env}
    }])
}

async fn lines(response: axum::response::Response) -> Vec<String> {
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    std::str::from_utf8(&body)
        .expect("UTF-8")
        .lines()
        .map(str::to_owned)
        .collect()
}

#[tokio::test]
async fn restricted_replay_admits_only_a_fully_permitted_session() {
    let (Some(endpoint), Some(_url)) = (
        service("TURMERIC_S3_ENDPOINT"),
        service("TURMERIC_CLICKHOUSE_URL"),
    ) else {
        eprintln!("skipping: object storage is not configured");
        return;
    };
    let storage = storage(endpoint);
    let lookup: KekLookup = Arc::new(|kid: &str| (kid == "rk1").then_some(KEK_BYTES));
    let suffix = Uuid::new_v4().simple().to_string();
    let project = format!("rpa-{}", &suffix[..12]);
    let other = format!("rpb-{}", &suffix[..12]);
    let world = world(&project, &other).await;

    let permitted = "permitted";
    let excluded = "excluded";
    let mixed = "mixed";
    let foreign = "foreign";
    let (permitted_dek, permitted_key) = open(&storage, &project, permitted, &lookup).await;
    let (excluded_dek, excluded_key) = open(&storage, &project, excluded, &lookup).await;
    let (mixed_dek, mixed_key) = open(&storage, &project, mixed, &lookup).await;
    let (foreign_dek, foreign_key) = open(&storage, &other, foreign, &lookup).await;

    let mut records = Vec::new();
    let mut expected = Vec::new();
    for seq in 0..2 {
        let events = event(permitted, seq, "prod");
        expected.push(serde_json::to_string(&events[0]).expect("event"));
        records.push(
            put_chunk(
                &storage,
                ChunkSpec {
                    project: &project,
                    session: permitted,
                    seq,
                    dek: permitted_dek.as_slice().try_into().expect("dek"),
                    key_ref: &permitted_key,
                    events: &events,
                    assets: &[],
                },
            )
            .await,
        );
    }
    expected.push(serde_json::to_string(&event(permitted, 100, "asset")[0]).expect("asset event"));
    let excluded_events = event(excluded, 0, "dev");
    records.push(
        put_chunk(
            &storage,
            ChunkSpec {
                project: &project,
                session: excluded,
                seq: 0,
                dek: excluded_dek.as_slice().try_into().expect("dek"),
                key_ref: &excluded_key,
                events: &excluded_events,
                assets: &[],
            },
        )
        .await,
    );
    for (seq, env) in [(0u64, "prod"), (1, "dev")] {
        let events = event(mixed, seq, env);
        records.push(
            put_chunk(
                &storage,
                ChunkSpec {
                    project: &project,
                    session: mixed,
                    seq,
                    dek: mixed_dek.as_slice().try_into().expect("dek"),
                    key_ref: &mixed_key,
                    events: &events,
                    assets: &[],
                },
            )
            .await,
        );
    }
    let mut foreign_records = Vec::new();
    let foreign_events = event(foreign, 0, "prod");
    foreign_records.push(
        put_chunk(
            &storage,
            ChunkSpec {
                project: &other,
                session: foreign,
                seq: 0,
                dek: foreign_dek.as_slice().try_into().expect("dek"),
                key_ref: &foreign_key,
                events: &foreign_events,
                assets: &[],
            },
        )
        .await,
    );
    turmeric_store::capture::insert_replay(
        &world.admin,
        &IngestedReplayIndex {
            project_id: project.clone(),
            records,
        },
        &project,
        365,
    )
    .await
    .expect("project index");
    turmeric_store::capture::insert_replay(
        &world.admin,
        &IngestedReplayIndex {
            project_id: other.clone(),
            records: foreign_records,
        },
        &other,
        365,
    )
    .await
    .expect("foreign index");

    // The event rows the data view decides from. The permitted session is
    // entirely inside it, the excluded session entirely outside it, and the
    // mixed session has one of each.
    for (session, env) in [
        (permitted, "prod"),
        (excluded, "dev"),
        (mixed, "prod"),
        (mixed, "dev"),
    ] {
        world
            .admin
            .query(
                "INSERT INTO turmeric.events \
                 (project_id, uuid, event, distinct_id, session_id, ts, client_ts, sent_at, \
                  received_at, properties, person_properties, release, trace_id, span_id, \
                  batch_id, expire_at) \
                 VALUES (?, ?, '$pageview', 'anon', ?, now64(3), now64(3), now64(3), now64(3), \
                  ?, '{}', '', '', '', ?, now() + INTERVAL 1 DAY)",
            )
            .bind(&project)
            .bind(Uuid::new_v4())
            .bind(session)
            .bind(format!(r#"{{"env":"{env}"}}"#))
            .bind(format!("batch-{session}-{env}"))
            .execute()
            .await
            .expect("event");
    }

    let shared_asset = "a".repeat(64);
    let excluded_asset = "b".repeat(64);
    let shared_bytes = b"shared-stylesheet".to_vec();
    let excluded_bytes = b"excluded-stylesheet".to_vec();
    storage
        .put(
            &format!("assets/{project}/{shared_asset}"),
            Bytes::from(shared_bytes.clone()),
            None,
        )
        .await
        .expect("shared asset");
    storage
        .put(
            &format!("assets/{project}/{excluded_asset}"),
            Bytes::from(excluded_bytes.clone()),
            None,
        )
        .await
        .expect("excluded asset");
    let mut asset_records = Vec::new();
    for (session, dek, key, hash) in [
        (
            permitted,
            &permitted_dek,
            &permitted_key,
            shared_asset.as_str(),
        ),
        (
            excluded,
            &excluded_dek,
            &excluded_key,
            excluded_asset.as_str(),
        ),
        (mixed, &mixed_dek, &mixed_key, excluded_asset.as_str()),
    ] {
        let events = event(session, 100, "asset");
        let refs = vec![format!("assets/{project}/{hash}")];
        asset_records.push(
            put_chunk(
                &storage,
                ChunkSpec {
                    project: &project,
                    session,
                    seq: 100,
                    dek: dek.as_slice().try_into().expect("dek"),
                    key_ref: key,
                    events: &events,
                    assets: &refs,
                },
            )
            .await,
        );
    }
    turmeric_store::capture::insert_replay(
        &world.admin,
        &IngestedReplayIndex {
            project_id: project.clone(),
            records: asset_records,
        },
        &format!("assets-{project}"),
        365,
    )
    .await
    .expect("asset index");

    let readers = publish(&world, policy(json!([event_is("env", "prod")]))).await;
    let mut state = turmeric_api::AppState {
        control: world.control.clone(),
        sdk: None,
        clickhouse: world.admin.clone(),
        readers: Some(readers),
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: Some(storage.clone()),
        kek_lookup: Some(lookup),
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    };
    let app = router(state.clone());

    for token in [
        &world.member_token,
        &world.owner_token,
        &world.service_token,
    ] {
        let path = format!("/api/v1/projects/{project}/sessions/{permitted}/replay");
        let response = request(&app, "GET", &path, token).await;
        assert_eq!(response.status(), StatusCode::OK, "{token}");
        assert_eq!(lines(response).await, expected);
        let asset = request(&app, "GET", &format!("{path}/assets/{shared_asset}"), token).await;
        assert_eq!(asset.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(asset.into_body(), usize::MAX)
                .await
                .expect("asset"),
            shared_bytes
        );
    }

    for (session, hash) in [
        (excluded, &excluded_asset),
        (mixed, &excluded_asset),
        (foreign, &shared_asset),
    ] {
        let path = format!("/api/v1/projects/{project}/sessions/{session}/replay");
        let response = request(&app, "GET", &path, &world.member_token).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{session}");
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("denial");
        let text = String::from_utf8(body.to_vec()).expect("text");
        assert!(!text.contains("dev"), "{text}");
        assert!(!text.contains(&excluded_asset), "{text}");
        assert_eq!(
            request(
                &app,
                "GET",
                &format!("{path}/assets/{hash}"),
                &world.member_token
            )
            .await
            .status(),
            StatusCode::NOT_FOUND,
            "{session} asset"
        );
    }
    // The excluded asset stays closed even though its object and key exist and
    // another session in the same project is visible.
    assert_eq!(
        request(
            &app,
            "GET",
            &format!(
                "/api/v1/projects/{project}/sessions/{permitted}/replay/assets/{excluded_asset}"
            ),
            &world.member_token
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );

    // A platform token carries no access subject, so the replay routes add no
    // rule of their own and follow the shared `AppState::read_capability`.
    // Item 611 owns the spec §15 denial of platform data reads in that one
    // acquisition method; until it lands the shared method hands a platform
    // token the project reader. Whichever decision is current, this route's
    // own invariant holds: a platform read is a client-error denial or exactly
    // the permitted replay, never a widened body, a short stream or a server
    // error.
    let permitted_path = format!("/api/v1/projects/{project}/sessions/{permitted}/replay");
    let platform = request(&app, "GET", &permitted_path, &world.platform_token).await;
    let status = platform.status();
    if status == StatusCode::OK {
        assert_eq!(
            lines(platform).await,
            expected,
            "a platform token reads exactly the permitted replay"
        );
    } else {
        assert!(
            status.is_client_error(),
            "a platform replay is the permitted stream or a denial, got {status}"
        );
    }
    let platform_asset = request(
        &app,
        "GET",
        &format!("{permitted_path}/assets/{shared_asset}"),
        &world.platform_token,
    )
    .await;
    let status = platform_asset.status();
    if status == StatusCode::OK {
        assert_eq!(
            to_bytes(platform_asset.into_body(), usize::MAX)
                .await
                .expect("platform asset"),
            shared_bytes
        );
    } else {
        assert!(
            status.is_client_error(),
            "a platform asset is the permitted bytes or a denial, got {status}"
        );
    }

    // A missing published surface fails closed instead of using the project
    // reader: drop the restricted credentials and keep the project reader.
    let mut bare = ReaderManifest::empty();
    let project_password = turmeric_chaccess::ensure_project(&world.admin, &world.project)
        .await
        .expect("project reader")
        .password;
    bare.set_project(&project, &project_password)
        .expect("bare project");
    state.readers = Some(ReaderFactory::new(world.url.clone(), bare));
    let bare_app = router(state);
    assert_eq!(
        request(
            &bare_app,
            "GET",
            &format!("/api/v1/projects/{project}/sessions/{permitted}/replay"),
            &world.member_token
        )
        .await
        .status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    // Shred keeps its own privileged authority: a data view neither grants nor
    // removes it, and a read restriction is not a partial shred. The restricted
    // member's own token still deletes the session key, and the missing key
    // then closes that session's stream and asset with the ordinary 404.
    assert_eq!(
        request(&app, "DELETE", &permitted_path, &world.member_token)
            .await
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        request(&app, "GET", &permitted_path, &world.member_token)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        request(
            &app,
            "GET",
            &format!("{permitted_path}/assets/{shared_asset}"),
            &world.member_token
        )
        .await
        .status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn a_hidden_session_id_fails_closed() {
    let (Some(endpoint), Some(_url)) = (
        service("TURMERIC_S3_ENDPOINT"),
        service("TURMERIC_CLICKHOUSE_URL"),
    ) else {
        eprintln!("skipping: object storage is not configured");
        return;
    };
    let storage = storage(endpoint);
    let lookup: KekLookup = Arc::new(|kid: &str| (kid == "rk1").then_some(KEK_BYTES));
    let suffix = Uuid::new_v4().simple().to_string();
    let project = format!("rph-{}", &suffix[..12]);
    let other = format!("rpi-{}", &suffix[..12]);
    let world = world(&project, &other).await;
    let readers = publish(
        &world,
        json!({
            "version": 1,
            "hidden_columns": ["events.session_id"],
            "hidden_keys": [],
            "data_view": [],
        }),
    )
    .await;
    let app = router(turmeric_api::AppState {
        control: world.control.clone(),
        sdk: None,
        clickhouse: world.admin.clone(),
        readers: Some(readers),
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: Some(storage),
        kek_lookup: Some(lookup),
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    });
    let path = format!("/api/v1/projects/{project}/sessions/any/replay");
    assert_eq!(
        request(&app, "GET", &path, &world.member_token)
            .await
            .status(),
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        request(
            &app,
            "GET",
            &format!("{path}/assets/{}", "a".repeat(64)),
            &world.member_token
        )
        .await
        .status(),
        StatusCode::FORBIDDEN
    );
}

#[tokio::test]
async fn a_deleted_actor_stops_the_stream_before_the_next_chunk() {
    let (Some(endpoint), Some(_url)) = (
        service("TURMERIC_S3_ENDPOINT"),
        service("TURMERIC_CLICKHOUSE_URL"),
    ) else {
        eprintln!("skipping: object storage is not configured");
        return;
    };
    let storage = storage(endpoint);
    let lookup: KekLookup = Arc::new(|kid: &str| (kid == "rk1").then_some(KEK_BYTES));
    let suffix = Uuid::new_v4().simple().to_string();
    let project = format!("rpd-{}", &suffix[..12]);
    let other = format!("rpe-{}", &suffix[..12]);
    let world = world(&project, &other).await;
    let session = "deleted";
    let (dek, key_ref) = open(&storage, &project, session, &lookup).await;
    let dek: &[u8; 32] = dek.as_slice().try_into().expect("dek");
    let mut records = Vec::new();
    for seq in 0..2 {
        records.push(
            put_chunk(
                &storage,
                ChunkSpec {
                    project: &project,
                    session,
                    seq,
                    dek,
                    key_ref: &key_ref,
                    events: &event(session, seq, "prod"),
                    assets: &[],
                },
            )
            .await,
        );
        world
            .admin
            .query(
                "INSERT INTO turmeric.events \
                 (project_id, uuid, event, distinct_id, session_id, ts, client_ts, sent_at, \
                  received_at, properties, person_properties, release, trace_id, span_id, \
                  batch_id, expire_at) \
                 VALUES (?, ?, '$pageview', 'anon', ?, now64(3), now64(3), now64(3), now64(3), \
                  '{\"env\":\"prod\"}', '{}', '', '', '', ?, now() + INTERVAL 1 DAY)",
            )
            .bind(&project)
            .bind(Uuid::new_v4())
            .bind(session)
            .bind(format!("batch-{session}-{seq}"))
            .execute()
            .await
            .expect("event");
    }
    turmeric_store::capture::insert_replay(
        &world.admin,
        &IngestedReplayIndex {
            project_id: project.clone(),
            records,
        },
        &project,
        365,
    )
    .await
    .expect("index");
    let readers = publish(&world, policy(json!([event_is("env", "prod")]))).await;
    let state = turmeric_api::AppState {
        control: world.control.clone(),
        sdk: None,
        clickhouse: world.admin.clone(),
        readers: Some(readers),
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: Some(storage),
        kek_lookup: Some(lookup),
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    };
    let app = router(state.clone());
    let path = format!("/api/v1/projects/{project}/sessions/{session}/replay");
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(&path)
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", world.member_token),
                )
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    use futures_util::StreamExt as _;
    let first = body.next().await.expect("first chunk").expect("bytes");
    assert!(
        std::str::from_utf8(&first)
            .expect("utf8")
            .contains("\"seq\":0")
    );
    world
        .control
        .remove_member(
            world.org,
            world.member,
            &turmeric_control::Precondition::unconditional(),
            false,
            &Actor::Platform,
        )
        .await
        .expect("remove member");
    let rest = body.next().await;
    assert!(rest.is_some_and(|frame| frame.is_err()), "stream stops");
    assert_eq!(
        request(&app, "GET", &path, &world.member_token)
            .await
            .status(),
        StatusCode::UNAUTHORIZED
    );
}

/// A stream that crosses a page boundary observes a policy change before the
/// next page is decrypted. Chunks already authorized stay delivered; the rest
/// of the session, and a fresh request, use the new authority.
#[tokio::test]
async fn a_policy_change_stops_the_stream_at_the_next_page() {
    let (Some(endpoint), Some(_url)) = (
        service("TURMERIC_S3_ENDPOINT"),
        service("TURMERIC_CLICKHOUSE_URL"),
    ) else {
        eprintln!("skipping: object storage is not configured");
        return;
    };
    let storage = storage(endpoint);
    let lookup: KekLookup = Arc::new(|kid: &str| (kid == "rk1").then_some(KEK_BYTES));
    let suffix = Uuid::new_v4().simple().to_string();
    let project = format!("rpm-{}", &suffix[..12]);
    let other = format!("rpn-{}", &suffix[..12]);
    let world = world(&project, &other).await;

    let session = "long";
    let (dek, key_ref) = open(&storage, &project, session, &lookup).await;
    let dek: &[u8; 32] = dek.as_slice().try_into().expect("dek");
    let mut records = Vec::new();
    let mut first_page = Vec::new();
    for seq in 0..(PAGE + 1) {
        let events = event(session, seq, "prod");
        if seq < PAGE {
            first_page.push(serde_json::to_string(&events[0]).expect("event"));
        }
        records.push(
            put_chunk(
                &storage,
                ChunkSpec {
                    project: &project,
                    session,
                    seq,
                    dek,
                    key_ref: &key_ref,
                    events: &events,
                    assets: &[],
                },
            )
            .await,
        );
    }
    turmeric_store::capture::insert_replay(
        &world.admin,
        &IngestedReplayIndex {
            project_id: project.clone(),
            records,
        },
        &project,
        365,
    )
    .await
    .expect("index");
    world
        .admin
        .query(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, client_ts, sent_at, \
              received_at, properties, person_properties, release, trace_id, span_id, \
              batch_id, expire_at) \
             VALUES (?, ?, '$pageview', 'anon', ?, now64(3), now64(3), now64(3), now64(3), \
              '{\"env\":\"prod\"}', '{}', '', '', '', ?, now() + INTERVAL 1 DAY)",
        )
        .bind(&project)
        .bind(Uuid::new_v4())
        .bind(session)
        .bind(format!("batch-{session}"))
        .execute()
        .await
        .expect("event");

    let created = world
        .control
        .create_access_policy(
            world.project.id,
            policy(json!([event_is("env", "prod")])),
            &Actor::Platform,
        )
        .await
        .expect("policy");
    world
        .control
        .assign_access_policy(
            world.project.id,
            AccessSubject::Member(world.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("assignment");
    let readers = mount(&world).await;
    let state = turmeric_api::AppState {
        control: world.control.clone(),
        sdk: None,
        clickhouse: world.admin.clone(),
        readers: Some(readers),
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects: Some(storage),
        kek_lookup: Some(lookup),
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        jwt_verifier: None,
        agent_runtime: None,
        query_cache: turmeric_api::query_cache::Cache::new(),
    };
    let app = router(state.clone());
    let path = format!("/api/v1/projects/{project}/sessions/{session}/replay");

    // Unrestricted, the whole session streams, including the page past 64.
    let open_response = request(&app, "GET", &path, &world.owner_token).await;
    assert_eq!(open_response.status(), StatusCode::OK);
    assert_eq!(lines(open_response).await.len(), (PAGE + 1) as usize);

    // The restricted member starts a stream. After the first page is in hand
    // the policy moves to a predicate the session fails, and the next page is
    // refused. The already delivered page stays intact.
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(&path)
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", world.member_token),
                )
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("response");
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    use futures_util::StreamExt as _;
    let mut delivered = Vec::new();
    for _ in 0..PAGE {
        let frame = body.next().await.expect("page chunk").expect("bytes");
        delivered.extend_from_slice(&frame);
    }
    world
        .control
        .update_access_policy(
            world.project.id,
            created.id,
            policy(json!([event_is("env", "staging")])),
            &Actor::Platform,
        )
        .await
        .expect("policy update");
    // The running request keeps the factory it started with; a rebuilt mount is
    // not visible to it. The boundary observes the new policy through the
    // control plane: the capability check compares the resolved authority with
    // the one the stream holds.
    let republished = mount(&world).await;
    let rest = body.next().await;
    let delivered_lines: Vec<&str> = std::str::from_utf8(&delivered)
        .expect("utf8")
        .lines()
        .collect();
    assert_eq!(delivered_lines, first_page);
    assert!(
        rest.is_some_and(|frame| frame.is_err()),
        "the page after the policy change is not delivered"
    );

    let fresh = router(turmeric_api::AppState {
        readers: Some(republished),
        ..state.clone()
    });
    assert_eq!(
        request(&fresh, "GET", &path, &world.member_token)
            .await
            .status(),
        StatusCode::NOT_FOUND
    );

    // A later restriction that still admits every event of the session keeps
    // its replay readable: a stopped stream is a closed boundary, not a
    // blanket disablement. The wider value set is a different restriction, so
    // it provisions a different surface, and a fresh request reads the whole
    // session through it.
    world
        .control
        .update_access_policy(
            world.project.id,
            created.id,
            policy(json!([event_in("env", &["prod", "staging"])])),
            &Actor::Platform,
        )
        .await
        .expect("policy widening");
    let widened = router(turmeric_api::AppState {
        readers: Some(mount(&world).await),
        ..state
    });
    let continued = request(&widened, "GET", &path, &world.member_token).await;
    assert_eq!(continued.status(), StatusCode::OK);
    assert_eq!(lines(continued).await.len(), (PAGE + 1) as usize);
}

/// The launched API role, the same `serve` a deployment runs, streams the
/// permitted session and its asset, then denies both after the assignment
/// moves the session outside the data view.
#[tokio::test]
async fn the_launched_api_follows_a_replay_assignment_change() {
    let (Some(endpoint), Some(_url)) = (
        service("TURMERIC_S3_ENDPOINT"),
        service("TURMERIC_CLICKHOUSE_URL"),
    ) else {
        eprintln!("skipping: object storage is not configured");
        return;
    };
    let nats_url = match service("TURMERIC_NATS_URL") {
        Some(url) => url,
        None => {
            eprintln!("skipping: NATS is not configured");
            return;
        }
    };
    let storage = storage(endpoint);
    let lookup: KekLookup = Arc::new(|kid: &str| (kid == "rk1").then_some(KEK_BYTES));
    let suffix = Uuid::new_v4().simple().to_string();
    let project = format!("rpl-{}", &suffix[..12]);
    let other = format!("rpq-{}", &suffix[..12]);
    let world = world(&project, &other).await;
    let session = "served";
    let (dek, key_ref) = open(&storage, &project, session, &lookup).await;
    let events = event(session, 0, "prod");
    let hash = "c".repeat(64);
    let asset = b"served-asset".to_vec();
    storage
        .put(
            &format!("assets/{project}/{hash}"),
            Bytes::from(asset.clone()),
            None,
        )
        .await
        .expect("asset");
    let record = put_chunk(
        &storage,
        ChunkSpec {
            project: &project,
            session,
            seq: 0,
            dek: dek.as_slice().try_into().expect("dek"),
            key_ref: &key_ref,
            events: &events,
            assets: &[format!("assets/{project}/{hash}")],
        },
    )
    .await;
    turmeric_store::capture::insert_replay(
        &world.admin,
        &IngestedReplayIndex {
            project_id: project.clone(),
            records: vec![record],
        },
        &project,
        365,
    )
    .await
    .expect("index");
    world
        .admin
        .query(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, client_ts, sent_at, \
              received_at, properties, person_properties, release, trace_id, span_id, \
              batch_id, expire_at) \
             VALUES (?, ?, '$pageview', 'anon', ?, now64(3), now64(3), now64(3), now64(3), \
              '{\"env\":\"prod\"}', '{}', '', '', '', ?, now() + INTERVAL 1 DAY)",
        )
        .bind(&project)
        .bind(Uuid::new_v4())
        .bind(session)
        .bind(format!("batch-{session}"))
        .execute()
        .await
        .expect("event");
    let created = world
        .control
        .create_access_policy(
            world.project.id,
            policy(json!([event_is("env", "prod")])),
            &Actor::Platform,
        )
        .await
        .expect("policy");
    world
        .control
        .assign_access_policy(
            world.project.id,
            AccessSubject::Member(world.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("assignment");
    let readers = mount(&world).await;
    let (addr, stop, task) = launch(
        &world,
        readers,
        storage.clone(),
        lookup.clone(),
        nats_url.clone(),
    )
    .await;
    let path = format!("/api/v1/projects/{project}/sessions/{session}/replay");
    let before = http(&addr, &path, &world.member_token).await;
    assert_eq!(before.status, 200, "{}", before.text());
    assert!(before.text().contains("\"env\":\"prod\""));
    let asset_before = http(&addr, &format!("{path}/assets/{hash}"), &world.member_token).await;
    assert_eq!(asset_before.status, 200);
    assert_eq!(asset_before.body, asset);
    let _ = stop.send(());
    task.await.expect("join").expect("serve");

    world
        .control
        .update_access_policy(
            world.project.id,
            created.id,
            policy(json!([event_is("env", "staging")])),
            &Actor::Platform,
        )
        .await
        .expect("policy update");
    let (addr, stop, task) = launch(&world, mount(&world).await, storage, lookup, nats_url).await;
    let after = http(&addr, &path, &world.member_token).await;
    assert_eq!(after.status, 404, "{}", after.text());
    assert!(!after.text().contains("prod"));
    let asset_after = http(&addr, &format!("{path}/assets/{hash}"), &world.member_token).await;
    assert_eq!(asset_after.status, 404);
    let _ = stop.send(());
    task.await.expect("join").expect("serve");
}

async fn launch(
    world: &World,
    readers: ReaderFactory,
    storage: Storage,
    lookup: KekLookup,
    nats_url: String,
) -> (
    std::net::SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let settings = turmeric_api::ServeSettings {
        listen: addr,
        control: world.control.clone(),
        sdk: None,
        clickhouse: world.admin.clone(),
        readers: Some(readers),
        objects: Some(storage),
        kek_lookup: Some(lookup),
        nats_url,
        nats_options: async_nats::ConnectOptions::new(),
        erasure_window: None,
        jwt_issuers: Vec::new(),
        agent_runtime: Default::default(),
    };
    let task = tokio::spawn(turmeric_api::serve(settings, async move {
        let _ = stopped.await;
    }));
    let started = std::time::Instant::now();
    while tokio::net::TcpStream::connect(addr).await.is_err() {
        assert!(!task.is_finished(), "the API exited before it listened");
        assert!(started.elapsed() < std::time::Duration::from_secs(10));
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    (addr, stop, task)
}

struct HttpReply {
    status: u16,
    body: Vec<u8>,
}

impl HttpReply {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

async fn http(addr: &std::net::SocketAddr, path: &str, token: &str) -> HttpReply {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nAuthorization: Bearer {token}\r\n\r\n"
    );
    stream.write_all(request.as_bytes()).await.expect("write");
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.expect("read");
    let text = String::from_utf8_lossy(&response);
    let (head, body) = text.split_once("\r\n\r\n").expect("http");
    let status = head
        .split_whitespace()
        .nth(1)
        .expect("status")
        .parse()
        .expect("status number");
    HttpReply {
        status,
        body: body.as_bytes().to_vec(),
    }
}
