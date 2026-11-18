//! Control-plane library tests against Postgres. They skip unless
//! `TURMERIC_DATABASE_URL` is set; `TURMERIC_REQUIRE_SERVICES=1` turns a missing
//! database into a failure. Each test uses unique org/project slugs, so the
//! tests may share the CI database.

use serde_json::json;
use sha2::{Digest, Sha256};
use turmeric_control::{
    Control, CreatedProject, EdgeCredential, ErasureSubjectKind, Error, NewErasure, NewProject,
    ProjectSettings, Result,
};
use uuid::Uuid;

fn database_url() -> Option<String> {
    match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => Some(url),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_DATABASE_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => None,
    }
}

async fn control() -> Option<Control> {
    let url = database_url()?;
    let control = Control::connect(&url).await.expect("connect to Postgres");
    control.migrate().await.expect("migrate the control schema");
    Some(control)
}

fn suffix() -> String {
    Uuid::new_v4().simple().to_string()
}

async fn seed(control: &Control, settings: ProjectSettings) -> CreatedProject {
    let suffix = suffix();
    let org = control
        .create_org(
            &format!("org-{suffix}"),
            "Test org",
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("create org");
    control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: format!("project-{suffix}"),
                name: "Test project".into(),
                ch_project_id: format!("ch-{suffix}"),
                origins: vec!["https://b.test".into(), "https://a.test".into()],
                settings,
            },
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("create project")
}

#[tokio::test]
async fn migrate_twice_is_idempotent() {
    let Some(control) = control().await else {
        eprintln!("skipping control migration against Postgres");
        return;
    };
    control.migrate().await.expect("second migrate");
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM schema_migrations WHERE version = 1")
        .fetch_one(control.pool())
        .await
        .expect("read migration record");
    assert_eq!(rows, 1);
}

#[tokio::test]
async fn project_round_trips_settings_origins_and_the_first_key() {
    let Some(control) = control().await else {
        eprintln!("skipping control project round trip");
        return;
    };
    let mut settings = ProjectSettings {
        consent_mode: "full".into(),
        token_ttl_secs: 120,
        edge_config_max_age_secs: 15,
        remote_config_version: 9,
        max_events_per_day: Some(10_000),
        ..ProjectSettings::default()
    };
    settings.remote_config["sample_rate"] = json!(0.25);
    let created = seed(&control, settings.clone()).await;
    assert!(created.signing_key.active);
    assert_eq!(created.signing_key.key_bytes.len(), 32);

    let read = control
        .read_project(created.project.id)
        .await
        .expect("read project");
    assert_eq!(read.project.ch_project_id, created.project.ch_project_id);
    assert_eq!(
        read.origins,
        ["https://a.test".to_owned(), "https://b.test".to_owned()]
    );
    assert_eq!(read.settings, settings);
    assert_eq!(read.signing_key.kid, created.signing_key.kid);
    assert_eq!(read.signing_key.key_bytes, created.signing_key.key_bytes);
    assert!(read.signing_key.active);
}

#[tokio::test]
async fn edge_credentials_store_only_the_hash_and_revoke_is_immediate() {
    let Some(control) = control().await else {
        eprintln!("skipping control edge credential test");
        return;
    };
    let created = seed(&control, ProjectSettings::default()).await;
    let other = seed(&control, ProjectSettings::default()).await;
    let credential = control
        .create_edge_credential(
            created.project.id,
            "test",
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("create credential");
    let secret = credential.secret.clone();

    let stored: Vec<u8> = sqlx::query_scalar(
        "SELECT secret_hash FROM edge_credentials WHERE id = $1 AND project_id = $2",
    )
    .bind(credential.credential.id)
    .bind(created.project.id)
    .fetch_one(control.pool())
    .await
    .expect("read stored hash");
    assert_ne!(stored, secret.as_bytes());
    assert_eq!(stored, Sha256::digest(secret.as_bytes()).to_vec());
    assert!(!format!("{credential:?}").contains(&secret));

    let listed: Vec<EdgeCredential> = control
        .edge_credentials(created.project.id)
        .await
        .expect("list credentials");
    assert_eq!(listed.len(), 1);
    assert!(!format!("{listed:?}").contains(&secret));

    let config = control
        .edge_authenticate(created.project.id, &secret)
        .await
        .expect("authenticate");
    assert_eq!(config.ch_project_id, created.project.ch_project_id);
    assert_eq!(config.active_kid, created.signing_key.kid);
    assert_eq!(
        config.allowed_origins,
        ["https://a.test".to_owned(), "https://b.test".to_owned()]
    );

    assert!(matches!(
        control.edge_authenticate(created.project.id, "wrong").await,
        Err(Error::Unauthorized)
    ));
    assert!(matches!(
        control.edge_authenticate(other.project.id, &secret).await,
        Err(Error::Unauthorized)
    ));
    assert!(matches!(
        control.edge_authenticate(created.project.id, "").await,
        Err(Error::Unauthorized)
    ));

    control
        .revoke_edge_credential(
            created.project.id,
            credential.credential.id,
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("revoke");
    assert!(matches!(
        control.edge_authenticate(created.project.id, &secret).await,
        Err(Error::Unauthorized)
    ));
    assert!(matches!(
        control
            .revoke_edge_credential(
                created.project.id,
                Uuid::new_v4(),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::NotFound("edge credential"))
    ));
}

#[tokio::test]
async fn rotation_keeps_the_old_key_and_leaves_exactly_one_active() {
    let Some(control) = control().await else {
        eprintln!("skipping control signing-key rotation");
        return;
    };
    let created = seed(&control, ProjectSettings::default()).await;
    let old_kid = created.signing_key.kid.clone();
    let old_bytes = created.signing_key.key_bytes.clone();

    let new_key = control
        .rotate_signing_key(created.project.id, &turmeric_control::Actor::Platform)
        .await
        .expect("rotate");
    assert!(new_key.active);
    assert_ne!(new_key.kid, old_kid);

    let keys = control
        .signing_keys(created.project.id)
        .await
        .expect("list keys");
    assert_eq!(keys.len(), 2);
    assert_eq!(
        keys.iter().filter(|key| key.active).count(),
        1,
        "exactly one active key"
    );
    let old = keys.iter().find(|key| key.kid == old_kid).expect("old key");
    assert!(!old.active);
    assert_eq!(old.key_bytes, old_bytes);
    let active = keys.iter().find(|key| key.active).expect("active key");
    assert_eq!(active.kid, new_key.kid);
    assert_eq!(active.key_bytes, new_key.key_bytes);

    let config = control
        .edge_authenticate(
            created.project.id,
            &control
                .create_edge_credential(
                    created.project.id,
                    "rotation",
                    &turmeric_control::Actor::Platform,
                )
                .await
                .expect("credential")
                .secret,
        )
        .await
        .expect("authenticate");
    assert_eq!(config.active_kid, new_key.kid);
    assert_eq!(config.active_key, new_key.key_bytes);

    assert!(matches!(
        control
            .revoke_signing_key(
                created.project.id,
                &new_key.kid,
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::Invalid(_))
    ));
    control
        .revoke_signing_key(
            created.project.id,
            &old_kid,
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("retire the old key");
    assert!(matches!(
        control
            .revoke_signing_key(
                created.project.id,
                &old_kid,
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::NotFound("signing key"))
    ));
}

#[tokio::test]
async fn adding_a_key_leaves_it_inactive_until_rotation() -> Result<()> {
    let Some(control) = control().await else {
        eprintln!("skipping control add-key test");
        return Ok(());
    };
    let created = seed(&control, ProjectSettings::default()).await;
    let kid = format!("k-{}", Uuid::new_v4().simple());
    let key = control
        .add_signing_key(
            created.project.id,
            &kid,
            vec![7u8; 32],
            &turmeric_control::Actor::Platform,
        )
        .await?;
    assert!(!key.active);
    let keys = control.signing_keys(created.project.id).await?;
    assert_eq!(keys.len(), 2);
    assert!(
        keys.iter()
            .any(|key| key.kid == kid && !key.active && key.key_bytes == [7u8; 32])
    );
    Ok(())
}

#[tokio::test]
async fn the_migration_lock_survives_a_commit_and_unlock_releases_it() {
    let Some(control) = control().await else {
        eprintln!("skipping migration lock against Postgres");
        return;
    };
    let mut held = control
        .lock_migrations()
        .await
        .expect("acquires the migration lock");
    held.ensure().await.expect("the holder still owns the lock");
    // A commit on another connection must not release a session lock, and a
    // second locker must wait rather than proceed alongside the holder.
    let racing = control.clone();
    let waiter = tokio::spawn(async move { racing.lock_migrations().await });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        !waiter.is_finished(),
        "a second locker acquired the lock while it was held"
    );
    held.unlock().await.expect("releases the migration lock");
    let mut second = waiter
        .await
        .expect("waiter task")
        .expect("acquires after release");
    second.ensure().await.expect("the new holder owns the lock");
    second.unlock().await.expect("releases the second lock");
}

#[tokio::test]
async fn endpoint_patterns_are_capped_per_project() {
    let Some(control) = control().await else {
        return;
    };
    let project = seed(&control, ProjectSettings::default()).await.project.id;
    let kind = turmeric_control::DefinitionKind::EndpointPatterns;
    let actor = turmeric_control::Actor::Platform;
    let rows = || std::collections::BTreeMap::new();
    for index in 0..32 {
        control
            .put_definition(
                project,
                kind,
                &format!("/saved/{index}"),
                json!({}),
                rows(),
                &actor,
            )
            .await
            .unwrap();
    }
    let refused = control
        .put_definition(project, kind, "/saved/32", json!({}), rows(), &actor)
        .await;
    assert!(
        matches!(refused, Err(Error::Invalid(_))),
        "a 33rd live pattern is refused"
    );
    // Replacing a live name adds nothing, and a tombstone frees its slot.
    control
        .put_definition(
            project,
            kind,
            "/saved/0",
            json!({"replaced": true}),
            rows(),
            &actor,
        )
        .await
        .unwrap();
    control
        .delete_definition(project, kind, "/saved/1", &actor)
        .await
        .unwrap();
    control
        .put_definition(project, kind, "/saved/32", json!({}), rows(), &actor)
        .await
        .unwrap();
    // A name becomes a RE2 `match` in every later Paths query, so one past
    // the byte cap is refused even when the project has a free slot.
    let oversized = "x".repeat(turmeric_protocol::MAX_ENDPOINT_PATTERN_BYTES + 1);
    let too_long = control
        .put_definition(project, kind, &oversized, json!({}), rows(), &actor)
        .await;
    assert!(
        matches!(too_long, Err(Error::Invalid(_))),
        "an endpoint name past the byte cap is refused"
    );
}

/// A deleted name stays as a tombstone in the ClickHouse mirror, so the number
/// of distinct names a project may ever store is bounded too. Reusing a name
/// updates its row and stays inside the bound.
#[tokio::test]
async fn endpoint_pattern_history_is_capped_per_project() {
    let Some(control) = control().await else {
        return;
    };
    let project = seed(&control, ProjectSettings::default()).await.project.id;
    let kind = turmeric_control::DefinitionKind::EndpointPatterns;
    let actor = turmeric_control::Actor::Platform;
    let rows = || std::collections::BTreeMap::new();
    for index in 0..turmeric_protocol::MAX_ENDPOINT_PATTERN_HISTORY {
        let name = format!("/history/{index}");
        control
            .put_definition(project, kind, &name, json!({}), rows(), &actor)
            .await
            .unwrap();
        control
            .delete_definition(project, kind, &name, &actor)
            .await
            .unwrap();
    }
    let refused = control
        .put_definition(
            project,
            kind,
            "/history/one-more",
            json!({}),
            rows(),
            &actor,
        )
        .await;
    assert!(
        matches!(refused, Err(Error::Invalid(_))),
        "a new name past the history cap is refused"
    );
    // A tombstoned name is reused, not added.
    control
        .put_definition(project, kind, "/history/0", json!({}), rows(), &actor)
        .await
        .unwrap();
    // A project that stored more names before the cap can still update one.
    // The row is inserted directly, which is the state an upgrade finds.
    let legacy = "/history/legacy";
    sqlx::query(
        "INSERT INTO definitions (id, project_id, kind, name, definition, version, updated_at) \
         VALUES ($1, $2, $3, $4, $5, 1, clock_timestamp())",
    )
    .bind(uuid::Uuid::new_v4())
    .bind(project)
    .bind(kind.as_str())
    .bind(legacy)
    .bind(json!({}))
    .execute(control.pool())
    .await
    .unwrap();
    control
        .put_definition(project, kind, legacy, json!({"kept": true}), rows(), &actor)
        .await
        .expect("an existing name past the cap is updated");
}

#[tokio::test]
async fn erasure_accepts_an_incompressible_identifier() {
    let Some(control) = control().await else {
        eprintln!("skipping the erasure request against Postgres");
        return;
    };
    let project = seed(&control, ProjectSettings::default()).await;
    // Random UUIDs do not compress, so the btree entry for the subject exceeds
    // its 2704-byte limit unless the live index uses a digest.
    let mut subject = String::new();
    while subject.len() < 3000 {
        subject.push_str(&Uuid::new_v4().simple().to_string());
    }
    subject.truncate(3000);
    let request = || NewErasure {
        project_id: project.project.id,
        principal: "test".into(),
        subject_kind: ErasureSubjectKind::DistinctId,
        subject: subject.clone(),
        delete_after: chrono::Utc::now(),
    };
    let (first, created) = control
        .create_erasure(request(), &turmeric_control::Actor::Platform)
        .await
        .expect("a 3000-byte subject is accepted");
    assert!(created);
    let (again, created) = control
        .create_erasure(request(), &turmeric_control::Actor::Platform)
        .await
        .expect("the live request is returned");
    assert!(!created);
    assert_eq!(first.id, again.id);
}
