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

#[tokio::test]
async fn test_account_rules_survive_an_older_replica_replacing_settings() {
    let Some(c) = control().await else { return };
    let actor = Actor::Platform;
    let suffix = Uuid::new_v4().simple().to_string();
    let org = c
        .create_org(&format!("org-{suffix}"), "Org", &actor)
        .await
        .unwrap();
    let filters: Vec<turmeric_query::PropertyFilter> = serde_json::from_value(json!([{
        "source": "person",
        "key": "email",
        "operator": "is",
        "values": [{"type": "string", "value": "qa@example.test"}]
    }]))
    .unwrap();
    let created = c
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "app".into(),
                name: "App".into(),
                ch_project_id: format!("ch-{suffix}"),
                origins: vec!["https://example.test".into()],
                settings: ProjectSettings {
                    timezone: "Europe/Zurich".into(),
                    test_account_filters: filters.clone(),
                    ..ProjectSettings::default()
                },
            },
            &actor,
        )
        .await
        .unwrap();
    let id = created.project.id;
    assert_eq!(c.settings(id).await.unwrap().test_account_filters, filters);

    // Creation records the initial settings, not an empty detail.
    let rows = c
        .list_audit(&AuditFilter {
            org: Some(org.id),
            ..Default::default()
        })
        .await
        .unwrap();
    let created_row = rows
        .iter()
        .find(|row| row.action == "project.create")
        .expect("project.create audit row");
    assert_eq!(created_row.details["timezone"], json!("Europe/Zurich"));
    assert_eq!(created_row.details["test_account_filters"], json!(1));

    // A version that predates the rules replaces the settings row with an
    // INSERT that names no rules column. They live in their own table and
    // survive, so a rolling upgrade cannot reset them. One connection: a
    // temporary table is connection-local, and the delete must be visible to
    // the insert (a single statement cannot see its own delete).
    let mut connection = c.pool().acquire().await.unwrap();
    sqlx::query(
        "CREATE TEMP TABLE old_settings AS SELECT * FROM project_settings WHERE project_id = $1",
    )
    .bind(id)
    .execute(&mut *connection)
    .await
    .unwrap();
    sqlx::query("DELETE FROM project_settings WHERE project_id = $1")
        .bind(id)
        .execute(&mut *connection)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO project_settings (
             project_id, retention_days, network_retention_days, token_ttl_secs,
             edge_config_max_age_secs, consent_mode, remote_config_version,
             remote_config, max_events_per_day, max_replay_bytes_per_day,
             max_network_body_bytes_per_day, max_console_records_per_day, timezone,
             max_concurrent_queries
         )
         SELECT project_id, retention_days, network_retention_days, token_ttl_secs,
                edge_config_max_age_secs, consent_mode, remote_config_version,
                remote_config, max_events_per_day, max_replay_bytes_per_day,
                max_network_body_bytes_per_day, max_console_records_per_day, timezone,
                max_concurrent_queries
           FROM old_settings",
    )
    .execute(&mut *connection)
    .await
    .expect("the old version's settings replacement");
    assert_eq!(c.settings(id).await.unwrap().test_account_filters, filters);

    // A settings document that names the list replaces it, including an
    // explicit empty list. One that omits the key keeps the stored rules,
    // which is what a client of a replica that predates the field sends.
    let mut kept = c.settings(id).await.unwrap();
    kept.timezone = "Europe/Berlin".into();
    kept.replace_test_account_filters = false;
    c.patch_project(
        id,
        ProjectPatch {
            settings: Some(kept),
            ..ProjectPatch::default()
        },
        &Precondition::unconditional(),
        &actor,
    )
    .await
    .unwrap();
    let after = c.settings(id).await.unwrap();
    assert_eq!(after.timezone, "Europe/Berlin");
    assert_eq!(after.test_account_filters, filters);

    let mut cleared = after.clone();
    cleared.test_account_filters.clear();
    cleared.replace_test_account_filters = true;
    c.patch_project(
        id,
        ProjectPatch {
            settings: Some(cleared),
            ..ProjectPatch::default()
        },
        &Precondition::unconditional(),
        &actor,
    )
    .await
    .unwrap();
    assert!(
        c.settings(id)
            .await
            .unwrap()
            .test_account_filters
            .is_empty()
    );

    let mut replaced = c.settings(id).await.unwrap();
    replaced.test_account_filters = filters.clone();
    replaced.replace_test_account_filters = true;
    c.patch_project(
        id,
        ProjectPatch {
            settings: Some(replaced),
            ..ProjectPatch::default()
        },
        &Precondition::unconditional(),
        &actor,
    )
    .await
    .unwrap();
    assert_eq!(c.settings(id).await.unwrap().test_account_filters, filters);

    // A remote-config-only patch is applied under the project lock onto the
    // stored document and must not touch the rules. The previous read of
    // `project_settings` alone decoded as an empty list and deleted them.
    let before = c.settings(id).await.unwrap();
    let mut remote = before.remote_config.clone();
    remote["sample_rate"] = json!(0.5);
    c.patch_project(
        id,
        ProjectPatch {
            remote_config: Some(remote),
            ..ProjectPatch::default()
        },
        &Precondition::unconditional(),
        &actor,
    )
    .await
    .unwrap();
    let stored = c.settings(id).await.unwrap();
    assert_eq!(stored.test_account_filters, filters);
    assert_eq!(stored.remote_config["sample_rate"], json!(0.5));
    assert_eq!(
        stored.remote_config_version,
        before.remote_config_version + 1
    );
}
