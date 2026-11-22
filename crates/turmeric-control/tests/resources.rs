//! Resource mutations exercised against real Postgres.
use serde_json::json;
use turmeric_control::*;
use uuid::Uuid;

async fn control() -> Option<Control> {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert!(std::env::var_os("TURMERIC_REQUIRE_SERVICES").is_none());
            return None;
        }
    };
    let control = Control::connect(&url).await.unwrap();
    control.migrate().await.unwrap();
    Some(control)
}

#[tokio::test]
async fn patches_validate_version_and_audit_atomically() {
    let Some(c) = control().await else { return };
    let actor = Actor::Platform;
    let suffix = Uuid::new_v4().simple().to_string();
    let org = c
        .create_org(&format!("org-{suffix}"), "Original", &actor)
        .await
        .unwrap();
    c.patch_org(
        org.id,
        OrgPatch {
            name: Some("Renamed".into()),
            ..Default::default()
        },
        &Precondition::unconditional(),
        &actor,
    )
    .await
    .unwrap();
    assert_eq!(c.read_org(org.id).await.unwrap().name, "Renamed");
    let p = c
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "app".into(),
                name: "App".into(),
                ch_project_id: suffix,
                origins: vec!["https://example.test".into()],
                settings: ProjectSettings::default(),
            },
            &actor,
        )
        .await
        .unwrap();
    let id = p.project.id;
    let mut settings = p.settings;
    settings.remote_config["sample_rate"] = json!(0.5);
    settings.remote_config_version = 999;
    let patch = || ProjectPatch {
        settings: Some(settings.clone()),
        ..Default::default()
    };
    c.patch_project(id, patch(), &Precondition::unconditional(), &actor)
        .await
        .unwrap();
    c.patch_project(id, patch(), &Precondition::unconditional(), &actor)
        .await
        .unwrap();
    assert_eq!(c.settings(id).await.unwrap().remote_config_version, 2);
    for key in REMOTE_CONFIG_KEYS {
        let mut bad = settings.clone();
        bad.remote_config[key] = json!(null);
        assert!(matches!(
            c.patch_project(
                id,
                ProjectPatch {
                    settings: Some(bad),
                    ..Default::default()
                },
                &Precondition::unconditional(),
                &actor
            )
            .await,
            Err(Error::Invalid(_))
        ));
    }
    for (key, value) in [
        ("sample_rate", json!(1.1)),
        ("sample_rate", json!(-0.1)),
        ("flush_interval_ms", json!(99)),
        ("flush_interval_ms", json!(100.5)),
    ] {
        let mut bad = settings.clone();
        bad.remote_config[key] = value;
        assert!(
            c.patch_project(
                id,
                ProjectPatch {
                    settings: Some(bad),
                    ..Default::default()
                },
                &Precondition::unconditional(),
                &actor
            )
            .await
            .is_err()
        );
    }
    for origin in [
        "https://EXAMPLE.test",
        "https://example.test/",
        "https://example.test:443",
    ] {
        assert!(
            c.patch_project(
                id,
                ProjectPatch {
                    origins: Some(vec![origin.into()]),
                    ..Default::default()
                },
                &Precondition::unconditional(),
                &actor
            )
            .await
            .is_err()
        );
    }
    // A failing audit insert must roll back the actual resource write too.
    let constraint = format!("reject_{}", id.simple());
    sqlx::query(&format!("ALTER TABLE audit_log ADD CONSTRAINT {constraint} CHECK (action <> 'project.update' OR project_id <> '{id}'::uuid) NOT VALID")).execute(c.pool()).await.unwrap();
    let result = c
        .patch_project(
            id,
            ProjectPatch {
                name: Some("Must roll back".into()),
                ..Default::default()
            },
            &Precondition::unconditional(),
            &actor,
        )
        .await;
    sqlx::query(&format!(
        "ALTER TABLE audit_log DROP CONSTRAINT {constraint}"
    ))
    .execute(c.pool())
    .await
    .unwrap();
    assert!(result.is_err());
    assert_eq!(c.read_project(id).await.unwrap().project.name, "App");
    assert_eq!(c.settings(id).await.unwrap().remote_config_version, 2);

    // Every resource mutator writes its audit row in the same transaction.
    let key_bytes = vec![7u8; 32];
    let added = c
        .add_signing_key(
            id,
            &format!("k-{}", Uuid::new_v4().simple()),
            key_bytes.clone(),
            &actor,
        )
        .await
        .unwrap();
    c.rotate_signing_key(id, None, &Precondition::unconditional(), &actor)
        .await
        .unwrap();
    c.revoke_signing_key(id, &added.kid, &Precondition::unconditional(), &actor)
        .await
        .unwrap();
    let credential = c.create_edge_credential(id, "edge", &actor).await.unwrap();
    c.revoke_edge_credential(
        id,
        credential.credential.id,
        &Precondition::unconditional(),
        &actor,
    )
    .await
    .unwrap();
    let rows = c
        .list_audit(&AuditFilter {
            org: Some(org.id),
            ..Default::default()
        })
        .await
        .unwrap();
    for action in [
        "org.create",
        "org.update",
        "project.create",
        "project.update",
        "signing_key.add",
        "signing_key.rotate",
        "signing_key.revoke",
        "edge_credential.create",
        "edge_credential.revoke",
    ] {
        assert!(
            rows.iter().any(|row| row.action == action),
            "missing audit action {action}"
        );
    }
    let dump: String = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(a))::text FROM audit_log a WHERE org_id = $1",
    )
    .bind(org.id)
    .fetch_one(c.pool())
    .await
    .unwrap();
    assert!(!dump.contains(&credential.secret));
    let key_hex = key_bytes
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    assert!(!dump.contains(&key_hex));
}

#[tokio::test]
async fn resolution_and_issuance_preserve_boundaries() {
    let Some(c) = control().await else { return };
    let suffix = Uuid::new_v4().simple().to_string();
    let org = c
        .create_org(&format!("org-{suffix}"), "Org", &Actor::Platform)
        .await
        .unwrap();
    let other = c
        .create_org(&format!("{suffix}-other"), "Other", &Actor::Platform)
        .await
        .unwrap();
    let p = c
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "app".into(),
                name: "App".into(),
                ch_project_id: suffix.clone(),
                origins: vec!["https://example.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let mut principal = Principal {
        org: Uuid::new_v4(),
        actor: Actor::Member(Uuid::new_v4()),
        role: Role::Owner,
        scopes: Scope::ALL.to_vec(),
        project: None,
    };
    assert!(matches!(
        c.resolve_project(p.project.id, &principal, Role::Viewer, Scope::ProjectsRead)
            .await,
        Err(Error::NotFound(_))
    ));
    principal.actor = Actor::Platform;
    assert_eq!(
        c.resolve_ch_project(&suffix, &principal, Role::Viewer, Scope::ProjectsRead)
            .await
            .unwrap()
            .id,
        p.project.id
    );
    let seen = c.list_orgs(&principal).await.unwrap();
    assert!(seen.iter().any(|o| o.id == org.id));
    assert!(seen.iter().any(|o| o.id == other.id));
    principal.project = Some(Uuid::new_v4());
    assert!(matches!(
        c.resolve_project(p.project.id, &principal, Role::Viewer, Scope::ProjectsRead)
            .await,
        Err(Error::NotFound(_))
    ));
    principal.org = org.id;
    principal.project = None;
    let member = c
        .add_member(
            org.id,
            "user",
            "user@example.test",
            Role::Owner,
            &Actor::Platform,
        )
        .await
        .unwrap();
    principal.actor = Actor::Member(member.id);
    let listed = c.list_orgs(&principal).await.unwrap();
    assert_eq!(
        listed.iter().map(|o| o.id).collect::<Vec<_>>(),
        vec![org.id]
    );
    let mut unscoped = principal.clone();
    unscoped.scopes.clear();
    assert!(matches!(
        c.list_orgs(&unscoped).await,
        Err(Error::Unauthorized)
    ));
    let new = || NewApiToken {
        org: org.id,
        actor: Actor::Platform,
        scopes: vec![Scope::ProjectsRead],
        project: None,
        min_role: Role::Viewer,
        expires_at: None,
    };
    assert!(matches!(
        c.issue_api_token(new(), &principal).await,
        Err(Error::Unauthorized)
    ));
    let mut token = new();
    token.actor = principal.actor.clone();
    let created = c.issue_api_token(token, &principal).await.unwrap();
    let summaries = c.list_api_tokens(org.id).await.unwrap();
    assert_eq!(summaries[0].scopes, vec![Scope::ProjectsRead]);
    assert_eq!(summaries[0].actor, principal.actor);
    assert!(!format!("{summaries:?}").contains(&created.plaintext));
    assert_eq!(
        c.member_by_reference(org.id, &Reference::parse("user"))
            .await
            .unwrap()
            .id,
        member.id
    );
    assert_eq!(c.list_members(org.id).await.unwrap()[0].id, member.id);
}
