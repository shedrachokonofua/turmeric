//! Control-plane library tests against Postgres. They skip unless
//! `TURMERIC_DATABASE_URL` is set; `TURMERIC_REQUIRE_SERVICES=1` turns a missing
//! database into a failure. Each test uses unique org/project slugs, so the
//! tests may share the CI database.

use serde_json::json;
use sha2::{Digest, Sha256};
use turmeric_control::{
    Control, CreatedProject, EdgeCredential, EdgeCredentialPut, EdgeCredentialWrite,
    ErasureSubjectKind, Error, NewErasure, NewProject, OwnerUpdate, Precondition, ProjectPatch,
    ProjectSettings, Result, SigningKey, Written,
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

/// The audit rows one resource has. A write that changes nothing adds none.
async fn audit_rows(control: &Control, resource: Uuid) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM audit_log WHERE resource_id = $1")
        .bind(resource)
        .fetch_one(control.pool())
        .await
        .expect("count audit rows")
}

/// Writes an edge credential's document under `id`, creating it when `id` is new.
async fn put_credential(
    control: &Control,
    project: Uuid,
    id: Uuid,
    name: &str,
    managed_by: OwnerUpdate,
    pre: &Precondition,
) -> Result<EdgeCredentialWrite> {
    let put = EdgeCredentialPut {
        name: name.to_owned(),
        managed_by,
    };
    control
        .put_edge_credential(project, id, put, pre, &turmeric_control::Actor::Platform)
        .await
}

/// Sets or releases a signing key's owner.
async fn update_key_owner(
    control: &Control,
    project: Uuid,
    kid: &str,
    owner: OwnerUpdate,
    pre: &Precondition,
) -> Result<SigningKey> {
    control
        .update_signing_key(project, kid, owner, pre, &turmeric_control::Actor::Platform)
        .await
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
    assert_eq!(created.project.version, 1);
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
            &Precondition::unconditional(),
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
                &Precondition::unconditional(),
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
        .rotate_signing_key(
            created.project.id,
            None,
            &Precondition::unconditional(),
            &turmeric_control::Actor::Platform,
        )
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
                &Precondition::unconditional(),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::Invalid(_))
    ));
    control
        .revoke_signing_key(
            created.project.id,
            &old_kid,
            &Precondition::unconditional(),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("retire the old key");
    // Revocation is idempotent: a repeat names the current version and changes nothing.
    control
        .revoke_signing_key(
            created.project.id,
            &old_kid,
            &Precondition::unconditional(),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("a repeated revoke is a no-op");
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
async fn edge_credential_put_creates_once_then_replays_without_a_secret() {
    let Some(control) = control().await else {
        eprintln!("skipping edge credential PUT replay");
        return;
    };
    let project = seed(&control, ProjectSettings::default()).await.project.id;
    let id = Uuid::new_v4();

    // A precondition on an absent credential never holds, not even `*`.
    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "imported",
            None,
            &Precondition::version(1)
        )
        .await,
        Err(Error::PreconditionFailed)
    ));
    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "imported",
            None,
            &Precondition::unconditional()
        )
        .await,
        Err(Error::PreconditionFailed)
    ));
    assert!(matches!(
        control.edge_credential(project, id).await,
        Err(Error::NotFound("edge credential"))
    ));

    let created = put_credential(
        &control,
        project,
        id,
        "imported",
        None,
        &Precondition::default(),
    )
    .await
    .expect("create under the id");
    assert!(created.written.created());
    assert_eq!(created.written.value().id, id);
    assert_eq!(created.written.value().version, 1);
    let secret = created
        .secret
        .clone()
        .expect("the create returns the secret");
    assert_eq!(audit_rows(&control, id).await, 1);

    // A replay must present the version it read. It then changes nothing.
    let replay = put_credential(
        &control,
        project,
        id,
        "imported",
        None,
        &Precondition::version(1),
    )
    .await
    .expect("replay");
    assert!(matches!(replay.written, Written::Unchanged(_)));
    assert_eq!(replay.written.value().version, 1);
    assert!(replay.secret.is_none(), "a replay never returns the secret");
    assert_eq!(audit_rows(&control, id).await, 1);

    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "imported",
            None,
            &Precondition::default()
        )
        .await,
        Err(Error::PreconditionRequired)
    ));

    control
        .edge_authenticate(project, &secret)
        .await
        .expect("the create secret authenticates");
}

#[tokio::test]
async fn edge_credential_updates_need_the_stored_version() {
    let Some(control) = control().await else {
        eprintln!("skipping edge credential update preconditions");
        return;
    };
    let project = seed(&control, ProjectSettings::default()).await.project.id;
    let created = control
        .create_edge_credential(project, "first", &turmeric_control::Actor::Platform)
        .await
        .expect("create credential");
    let id = created.credential.id;

    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "renamed",
            None,
            &Precondition::default()
        )
        .await,
        Err(Error::PreconditionRequired)
    ));
    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "renamed",
            None,
            &Precondition::version(2)
        )
        .await,
        Err(Error::PreconditionFailed)
    ));
    let stored = control
        .edge_credential(project, id)
        .await
        .expect("read credential");
    assert_eq!(stored.name, "first");
    assert_eq!(stored.version, 1);

    let updated = put_credential(
        &control,
        project,
        id,
        "renamed",
        None,
        &Precondition::version(1),
    )
    .await
    .expect("update at the stored version");
    assert!(matches!(updated.written, Written::Updated(_)));
    assert!(updated.secret.is_none(), "an update never returns a secret");
    assert_eq!(updated.written.value().version, 2);
    assert_eq!(updated.written.value().name, "renamed");

    // `*` matches any existing version.
    let starred = put_credential(
        &control,
        project,
        id,
        "starred",
        None,
        &Precondition::unconditional(),
    )
    .await
    .expect("update with *");
    assert_eq!(starred.written.value().version, 3);

    let rows = audit_rows(&control, id).await;
    let replay = put_credential(
        &control,
        project,
        id,
        "starred",
        None,
        &Precondition::version(3),
    )
    .await
    .expect("replay");
    assert!(matches!(replay.written, Written::Unchanged(_)));
    assert_eq!(replay.written.value().version, 3);
    assert_eq!(audit_rows(&control, id).await, rows);
}

#[tokio::test]
async fn edge_credential_revoke_needs_the_stored_version_and_repeats_change_nothing() {
    let Some(control) = control().await else {
        eprintln!("skipping edge credential revoke preconditions");
        return;
    };
    let project = seed(&control, ProjectSettings::default()).await.project.id;
    let created = control
        .create_edge_credential(project, "revocable", &turmeric_control::Actor::Platform)
        .await
        .expect("create credential");
    let id = created.credential.id;
    let secret = created.secret.clone();

    assert!(matches!(
        control
            .revoke_edge_credential(
                project,
                id,
                &Precondition::default(),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::PreconditionRequired)
    ));
    assert!(matches!(
        control
            .revoke_edge_credential(
                project,
                id,
                &Precondition::version(2),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::PreconditionFailed)
    ));
    control
        .edge_authenticate(project, &secret)
        .await
        .expect("refused revokes leave the credential active");

    control
        .revoke_edge_credential(
            project,
            id,
            &Precondition::version(1),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("revoke at the stored version");
    let revoked = control
        .edge_credential(project, id)
        .await
        .expect("read credential");
    assert!(revoked.revoked_at.is_some());
    assert_eq!(revoked.version, 2);
    assert!(matches!(
        control.edge_authenticate(project, &secret).await,
        Err(Error::Unauthorized)
    ));
    let rows = audit_rows(&control, id).await;
    assert_eq!(rows, 2, "the create and the revoke");

    // A revoked credential cannot be changed.
    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "later",
            None,
            &Precondition::version(2)
        )
        .await,
        Err(Error::Conflict(_))
    ));

    // Revoking again changes nothing: no version bump, no audit row.
    control
        .revoke_edge_credential(
            project,
            id,
            &Precondition::version(2),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("repeat revoke");
    assert_eq!(
        control
            .edge_credential(project, id)
            .await
            .expect("read credential")
            .version,
        2
    );
    assert_eq!(audit_rows(&control, id).await, rows);
}

#[tokio::test]
async fn owned_edge_credential_changes_only_with_its_owner_marker() {
    let Some(control) = control().await else {
        eprintln!("skipping owned edge credential test");
        return;
    };
    let project = seed(&control, ProjectSettings::default()).await.project.id;
    let id = Uuid::new_v4();

    // Claiming needs the new owner's marker; a refused claim creates nothing.
    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "owned",
            Some(Some("tofu".to_owned())),
            &Precondition::default()
        )
        .await,
        Err(Error::ManagedBy(_))
    ));
    assert!(matches!(
        control.edge_credential(project, id).await,
        Err(Error::NotFound(_))
    ));

    let claimed = put_credential(
        &control,
        project,
        id,
        "owned",
        Some(Some("tofu".to_owned())),
        &Precondition::default().with_marker("tofu"),
    )
    .await
    .expect("claim with the marker");
    assert!(claimed.written.created());
    assert_eq!(claimed.written.value().managed_by.as_deref(), Some("tofu"));
    let secret = claimed
        .secret
        .clone()
        .expect("the create returns the secret");

    // While owned, every mutation presents the marker: unmarked, unconditional,
    // mismatched and no-op writes are all refused.
    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "renamed",
            None,
            &Precondition::version(1)
        )
        .await,
        Err(Error::ManagedBy(_))
    ));
    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "renamed",
            None,
            &Precondition::unconditional()
        )
        .await,
        Err(Error::ManagedBy(_))
    ));
    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "renamed",
            None,
            &Precondition::version(1).with_marker("ui")
        )
        .await,
        Err(Error::ManagedBy(_))
    ));
    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "owned",
            None,
            &Precondition::version(1)
        )
        .await,
        Err(Error::ManagedBy(_))
    ));
    assert!(matches!(
        control
            .revoke_edge_credential(
                project,
                id,
                &Precondition::version(1),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::ManagedBy(_))
    ));
    control
        .edge_authenticate(project, &secret)
        .await
        .expect("refused writes leave the credential active");
    assert_eq!(
        control
            .edge_credential(project, id)
            .await
            .expect("read credential")
            .version,
        1
    );

    // With the marker, an update succeeds and keeps the owner.
    let renamed = put_credential(
        &control,
        project,
        id,
        "renamed",
        None,
        &Precondition::version(1).with_marker("tofu"),
    )
    .await
    .expect("update with the marker");
    assert!(matches!(renamed.written, Written::Updated(_)));
    assert_eq!(renamed.written.value().version, 2);
    assert_eq!(renamed.written.value().managed_by.as_deref(), Some("tofu"));

    // Transfer to another owner is refused: release first.
    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "renamed",
            Some(Some("ui".to_owned())),
            &Precondition::version(2).with_marker("tofu")
        )
        .await,
        Err(Error::ManagedBy(_))
    ));
    // Releasing needs the current owner's marker.
    assert!(matches!(
        put_credential(
            &control,
            project,
            id,
            "renamed",
            Some(None),
            &Precondition::version(2)
        )
        .await,
        Err(Error::ManagedBy(_))
    ));
    let released = put_credential(
        &control,
        project,
        id,
        "renamed",
        Some(None),
        &Precondition::version(2).with_marker("tofu"),
    )
    .await
    .expect("release with the current owner's marker");
    assert!(matches!(released.written, Written::Updated(_)));
    assert_eq!(released.written.value().managed_by, None);
    assert_eq!(released.written.value().version, 3);

    // Released, the credential takes unmarked updates again.
    let free = put_credential(
        &control,
        project,
        id,
        "free",
        None,
        &Precondition::version(3),
    )
    .await
    .expect("unmarked update after release");
    assert_eq!(free.written.value().version, 4);
}

#[tokio::test]
async fn signing_key_claim_and_release_move_the_project_version() {
    let Some(control) = control().await else {
        eprintln!("skipping signing key owner test");
        return;
    };
    let created = seed(&control, ProjectSettings::default()).await;
    let project = created.project.id;
    let kid = created.signing_key.kid.clone();

    // Claiming without the new owner's marker is refused and changes nothing.
    assert!(matches!(
        update_key_owner(
            &control,
            project,
            &kid,
            Some(Some("tofu".to_owned())),
            &Precondition::version(1)
        )
        .await,
        Err(Error::ManagedBy(_))
    ));
    assert_eq!(
        control
            .signing_key(project, &kid)
            .await
            .expect("read key")
            .managed_by,
        None
    );

    // The active key is embedded in the project read, so claiming it moves the
    // project version too.
    let claimed = update_key_owner(
        &control,
        project,
        &kid,
        Some(Some("tofu".to_owned())),
        &Precondition::version(1).with_marker("tofu"),
    )
    .await
    .expect("claim with the marker");
    assert_eq!(claimed.version, 2);
    assert_eq!(claimed.managed_by.as_deref(), Some("tofu"));
    assert_eq!(
        control
            .read_project(project)
            .await
            .expect("read project")
            .project
            .version,
        2
    );

    // Restating the stored owner changes nothing: no version bump.
    let same = update_key_owner(
        &control,
        project,
        &kid,
        Some(Some("tofu".to_owned())),
        &Precondition::version(2).with_marker("tofu"),
    )
    .await
    .expect("restating the owner");
    assert_eq!(same.version, 2);
    assert_eq!(
        control
            .read_project(project)
            .await
            .expect("read project")
            .project
            .version,
        2
    );

    // Once owned, the marker is needed on every write, and an update still
    // needs If-Match.
    assert!(matches!(
        update_key_owner(
            &control,
            project,
            &kid,
            None,
            &Precondition::default().with_marker("tofu")
        )
        .await,
        Err(Error::PreconditionRequired)
    ));
    assert!(matches!(
        update_key_owner(
            &control,
            project,
            &kid,
            None,
            &Precondition::version(1).with_marker("tofu")
        )
        .await,
        Err(Error::PreconditionFailed)
    ));
    assert!(matches!(
        update_key_owner(&control, project, &kid, None, &Precondition::version(2)).await,
        Err(Error::ManagedBy(_))
    ));
    // Transfer to another owner is refused: release first.
    assert!(matches!(
        update_key_owner(
            &control,
            project,
            &kid,
            Some(Some("ui".to_owned())),
            &Precondition::version(2).with_marker("tofu")
        )
        .await,
        Err(Error::ManagedBy(_))
    ));
    // Releasing needs the current owner's marker.
    assert!(matches!(
        update_key_owner(
            &control,
            project,
            &kid,
            Some(None),
            &Precondition::version(2)
        )
        .await,
        Err(Error::ManagedBy(_))
    ));

    let released = update_key_owner(
        &control,
        project,
        &kid,
        Some(None),
        &Precondition::version(2).with_marker("tofu"),
    )
    .await
    .expect("release with the current owner's marker");
    assert_eq!(released.managed_by, None);
    assert_eq!(released.version, 3);
    assert_eq!(
        control
            .read_project(project)
            .await
            .expect("read project")
            .project
            .version,
        3
    );
}

#[tokio::test]
async fn revoking_an_inactive_signing_key_needs_its_version() {
    let Some(control) = control().await else {
        eprintln!("skipping inactive signing key revoke preconditions");
        return;
    };
    let created = seed(&control, ProjectSettings::default()).await;
    let project = created.project.id;
    let kid = format!("k-{}", suffix());
    let added = control
        .add_signing_key(
            project,
            &kid,
            vec![7u8; 32],
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("add an inactive key");

    assert!(matches!(
        control
            .revoke_signing_key(
                project,
                &kid,
                &Precondition::default(),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::PreconditionRequired)
    ));
    assert!(matches!(
        control
            .revoke_signing_key(
                project,
                &kid,
                &Precondition::version(added.version + 1),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::PreconditionFailed)
    ));
    control
        .signing_key(project, &kid)
        .await
        .expect("refused revokes keep the key");

    control
        .revoke_signing_key(
            project,
            &kid,
            &Precondition::version(added.version),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("revoke at the stored version");
    assert!(matches!(
        control.signing_key(project, &kid).await,
        Err(Error::NotFound("signing key"))
    ));
}

#[tokio::test]
async fn signing_key_writes_use_the_key_owner_not_the_project_owner() {
    let Some(control) = control().await else {
        eprintln!("skipping managed signing key test");
        return;
    };
    let created = seed(&control, ProjectSettings::default()).await;
    let project = created.project.id;
    let kid = created.signing_key.kid.clone();
    let owned = control
        .patch_project(
            project,
            ProjectPatch {
                managed_by: Some(Some("tofu".to_owned())),
                ..ProjectPatch::default()
            },
            &Precondition::version(1).with_marker("tofu"),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("claim the project");
    assert_eq!(owned.project.version, 2);

    // The key is a separate resource. Its owner, not the project's, governs it:
    // claiming it for `ui` needs `ui`'s marker and the project owner is not
    // consulted.
    assert!(matches!(
        update_key_owner(
            &control,
            project,
            &kid,
            Some(Some("ui".to_owned())),
            &Precondition::version(1),
        )
        .await,
        Err(Error::ManagedBy(_))
    ));
    let claimed = update_key_owner(
        &control,
        project,
        &kid,
        Some(Some("ui".to_owned())),
        &Precondition::version(1).with_marker("ui"),
    )
    .await
    .expect("claim the key with its own marker");
    assert_eq!(claimed.managed_by.as_deref(), Some("ui"));

    // The active key is embedded in the project, so the claim moves the project
    // version as well.
    assert!(
        control
            .read_project(project)
            .await
            .expect("read project")
            .project
            .version
            > 2
    );

    // The key is unowned, so its own owner rule asks for no marker even though
    // the project is managed.
    let old = control
        .add_signing_key(
            project,
            "old",
            vec![9u8; 32],
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("add an inactive key");
    control
        .revoke_signing_key(
            project,
            "old",
            &Precondition::version(old.version),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("revoke an unowned key");
}

#[tokio::test]
async fn rotation_ignores_the_project_owner_and_claims_the_new_key_with_its_marker() {
    let Some(control) = control().await else {
        eprintln!("skipping rotation owner test");
        return;
    };
    let created = seed(&control, ProjectSettings::default()).await;
    let project = created.project.id;

    let owned = control
        .patch_project(
            project,
            ProjectPatch {
                managed_by: Some(Some("tofu".to_owned())),
                ..ProjectPatch::default()
            },
            &Precondition::version(1).with_marker("tofu"),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("claim the project");
    assert_eq!(owned.project.version, 2);
    assert_eq!(owned.project.managed_by.as_deref(), Some("tofu"));

    // Rotation creates a key, so If-Match is optional, and the active key is
    // unowned: the project owner is not consulted.
    let rotated = control
        .rotate_signing_key(
            project,
            None,
            &Precondition::default(),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("rotate an unowned key");
    assert!(rotated.active);
    assert_eq!(rotated.managed_by, None);
    assert_eq!(
        control
            .read_project(project)
            .await
            .expect("read project")
            .project
            .version,
        3
    );

    // A stale If-Match on rotation is refused.
    assert!(matches!(
        control
            .rotate_signing_key(
                project,
                None,
                &Precondition::version(2).with_marker("tofu"),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::PreconditionFailed)
    ));

    // Claiming the new key needs that key's owner marker.
    assert!(matches!(
        control
            .rotate_signing_key(
                project,
                Some("ui".to_owned()),
                &Precondition::default().with_marker("tofu"),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::ManagedBy(_))
    ));
    let claimed = control
        .rotate_signing_key(
            project,
            Some("tofu".to_owned()),
            &Precondition::default().with_marker("tofu"),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("claim the new key with its marker");
    assert_eq!(claimed.managed_by.as_deref(), Some("tofu"));

    let keys = control.signing_keys(project).await.expect("list keys");
    let active: Vec<&SigningKey> = keys.iter().filter(|key| key.active).collect();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].kid, claimed.kid);
}

#[tokio::test]
async fn rotation_deactivates_the_active_key_only_with_its_owners_marker() {
    let Some(control) = control().await else {
        eprintln!("skipping rotation of an owned active key");
        return;
    };
    let created = seed(&control, ProjectSettings::default()).await;
    let project = created.project.id;
    let kid = created.signing_key.kid.clone();

    // Only the key is claimed; the project itself stays unowned.
    update_key_owner(
        &control,
        project,
        &kid,
        Some(Some("tofu".to_owned())),
        &Precondition::version(1).with_marker("tofu"),
    )
    .await
    .expect("claim the active key");

    // Rotation deactivates that key, which mutates an owned resource, so the
    // key's owner must be presented.
    assert!(matches!(
        control
            .rotate_signing_key(
                project,
                None,
                &Precondition::default(),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::ManagedBy(_))
    ));
    assert!(
        control
            .signing_key(project, &kid)
            .await
            .expect("read key")
            .active
    );

    control
        .rotate_signing_key(
            project,
            None,
            &Precondition::default().with_marker("tofu"),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("rotate with the key's marker");
    let retired = control.signing_key(project, &kid).await.expect("read key");
    assert!(!retired.active);
    assert_eq!(retired.managed_by.as_deref(), Some("tofu"));
}

#[tokio::test]
async fn project_patch_needs_the_stored_version_and_a_no_op_keeps_it() {
    let Some(control) = control().await else {
        eprintln!("skipping project patch preconditions");
        return;
    };
    let created = seed(&control, ProjectSettings::default()).await;
    let project = created.project.id;
    let patch = || ProjectPatch {
        name: Some("Renamed".to_owned()),
        ..ProjectPatch::default()
    };

    assert!(matches!(
        control
            .patch_project(
                project,
                patch(),
                &Precondition::default(),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::PreconditionRequired)
    ));
    assert!(matches!(
        control
            .patch_project(
                project,
                patch(),
                &Precondition::version(2),
                &turmeric_control::Actor::Platform
            )
            .await,
        Err(Error::PreconditionFailed)
    ));

    let renamed = control
        .patch_project(
            project,
            patch(),
            &Precondition::version(1),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("patch at the stored version");
    assert_eq!(renamed.project.name, "Renamed");
    assert_eq!(renamed.project.version, 2);

    // A patch that changes nothing keeps the version and writes no audit row.
    let rows = audit_rows(&control, project).await;
    let same = control
        .patch_project(
            project,
            patch(),
            &Precondition::version(2),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("no-op patch");
    assert_eq!(same.project.version, 2);
    assert_eq!(audit_rows(&control, project).await, rows);
}

#[tokio::test]
async fn member_subject_preflight_agrees_with_uuid_parsing() {
    let Some(control) = control().await else {
        eprintln!("skipping member subject preflight against Postgres");
        return;
    };
    let id = "550e8400-e29b-41d4-a716-446655440000";
    let simple = id.replace('-', "");
    let candidates = [
        id.to_owned(),
        id.to_uppercase(),
        simple.clone(),
        simple.to_uppercase(),
        format!("{{{id}}}"),
        format!("{{{simple}}}"),
        format!("urn:uuid:{id}"),
        format!("URN:UUID:{id}"),
        format!("urn:uuid:{simple}"),
        "550e8400e29b-41d4-a716-446655440000".to_owned(),
        "550e8400-e29b41d4-a716-446655440000".to_owned(),
        "550e8400-e29b-41d4-a716446655440000".to_owned(),
        format!("x{id}"),
        format!("{id}0"),
        "auth0|user-1".to_owned(),
        String::new(),
    ];
    for candidate in candidates {
        let expected = uuid::Uuid::parse_str(&candidate)
            .ok()
            .map(|parsed| parsed.simple().to_string());
        let got: Option<String> = sqlx::query_scalar("SELECT subject_uuid_hex($1)")
            .bind(&candidate)
            .fetch_one(control.pool())
            .await
            .expect("the preflight function");
        assert_eq!(got, expected, "subject {candidate:?}");
    }
}

#[tokio::test]
async fn a_reused_service_account_name_never_matches_an_older_tag() {
    let Some(control) = control().await else {
        return;
    };
    let suffix = suffix();
    let org = control
        .create_org(
            &format!("sa-{suffix}"),
            "Accounts",
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("create org");
    let first = control
        .create_service_account(org.id, "bot", &turmeric_control::Actor::Platform)
        .await
        .expect("create the first account");
    let renamed = control
        .put_service_account(
            org.id,
            &turmeric_control::Reference::by_id(first.id),
            turmeric_control::ServiceAccountPut {
                name: Some("bot-old".to_owned()),
                disabled: false,
                managed_by: None,
            },
            &Precondition::version(1),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("rename through the UUID")
        .into_inner();
    let second = control
        .create_service_account(org.id, "bot", &turmeric_control::Actor::Platform)
        .await
        .expect("reuse the freed name");
    assert!(
        second.version > renamed.version,
        "a reused name continues the version sequence"
    );
    assert!(
        matches!(
            control
                .put_service_account(
                    org.id,
                    &turmeric_control::Reference::parse("bot"),
                    turmeric_control::ServiceAccountPut {
                        name: None,
                        disabled: false,
                        managed_by: None,
                    },
                    &Precondition::version(1),
                    &turmeric_control::Actor::Platform,
                )
                .await,
            Err(Error::PreconditionFailed)
        ),
        "the old tag must not match the replacement"
    );
}

#[tokio::test]
async fn endpoint_patterns_are_capped_per_project() {
    let Some(control) = control().await else {
        return;
    };
    let project = seed(&control, ProjectSettings::default()).await.project.id;
    let kind = turmeric_control::DefinitionKind::EndpointPatterns;
    let actor = turmeric_control::Actor::Platform;
    let put = |_name: &str, definition: serde_json::Value| turmeric_control::DefinitionPut {
        definition,
        rows: std::collections::BTreeMap::new(),
        managed_by: None,
    };
    for index in 0..32 {
        let name = format!("/saved/{index}");
        control
            .put_definition(
                project,
                kind,
                &turmeric_control::Reference::parse(&name),
                put(&name, json!({})),
                &Precondition::default(),
                &actor,
            )
            .await
            .unwrap();
    }
    let refused = control
        .put_definition(
            project,
            kind,
            &turmeric_control::Reference::parse("/saved/32"),
            put("/saved/32", json!({})),
            &Precondition::default(),
            &actor,
        )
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
            &turmeric_control::Reference::parse("/saved/0"),
            put("/saved/0", json!({"replaced": true})),
            &Precondition::unconditional(),
            &actor,
        )
        .await
        .unwrap();
    control
        .delete_definition(
            project,
            kind,
            &turmeric_control::Reference::parse("/saved/1"),
            &Precondition::unconditional(),
            &actor,
        )
        .await
        .unwrap();
    control
        .put_definition(
            project,
            kind,
            &turmeric_control::Reference::parse("/saved/32"),
            put("/saved/32", json!({})),
            &Precondition::default(),
            &actor,
        )
        .await
        .unwrap();
    // A name becomes a RE2 `match` in every later Paths query, so one past
    // the byte cap is refused even when the project has a free slot.
    let oversized = "x".repeat(turmeric_protocol::MAX_ENDPOINT_PATTERN_BYTES + 1);
    let too_long = control
        .put_definition(
            project,
            kind,
            &turmeric_control::Reference::parse(&oversized),
            put(&oversized, json!({})),
            &Precondition::default(),
            &actor,
        )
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
    let put = |_name: &str, definition: serde_json::Value| turmeric_control::DefinitionPut {
        definition,
        rows: std::collections::BTreeMap::new(),
        managed_by: None,
    };
    for index in 0..turmeric_protocol::MAX_ENDPOINT_PATTERN_HISTORY {
        let name = format!("/history/{index}");
        control
            .put_definition(
                project,
                kind,
                &turmeric_control::Reference::parse(&name),
                put(&name, json!({})),
                &Precondition::default(),
                &actor,
            )
            .await
            .unwrap();
        control
            .delete_definition(
                project,
                kind,
                &turmeric_control::Reference::parse(&name),
                &Precondition::unconditional(),
                &actor,
            )
            .await
            .unwrap();
    }
    let refused = control
        .put_definition(
            project,
            kind,
            &turmeric_control::Reference::parse("/history/one-more"),
            put("/history/one-more", json!({})),
            &Precondition::default(),
            &actor,
        )
        .await;
    assert!(
        matches!(refused, Err(Error::Invalid(_))),
        "a new name past the history cap is refused"
    );
    // A tombstoned name is reused, not added.
    control
        .put_definition(
            project,
            kind,
            &turmeric_control::Reference::parse("/history/0"),
            put("/history/0", json!({})),
            &Precondition::default(),
            &actor,
        )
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
        .put_definition(
            project,
            kind,
            &turmeric_control::Reference::parse(legacy),
            put(legacy, json!({"kept": true})),
            &Precondition::unconditional(),
            &actor,
        )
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
