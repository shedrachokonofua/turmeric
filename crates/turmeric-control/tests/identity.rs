//! Identity, token and audit behavior against real Postgres. The tests skip
//! without `TURMERIC_DATABASE_URL`; `TURMERIC_REQUIRE_SERVICES=1` makes that a
//! failure. Each test creates its own org, so they may share a database.

use chrono::{Duration, Utc};
use sha2::{Digest, Sha256};
use sqlx::Row as _;
use turmeric_control::{
    Actor, AuditFilter, AuditRow, Control, NewApiToken, NewProject, Principal, ProjectSettings,
    Role, Scope, export_ocsf_jsonl, require, require_project, to_ocsf,
};
use uuid::Uuid;

async fn setup() -> Option<(Control, Uuid)> {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert_ne!(
                std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
                Ok("1"),
                "TURMERIC_DATABASE_URL must be set when TURMERIC_REQUIRE_SERVICES=1"
            );
            return None;
        }
    };
    let control = Control::connect(&url).await.expect("connect to Postgres");
    control.migrate().await.expect("migrate the control schema");
    let org = control
        .create_org(
            &format!("identity-{}", Uuid::new_v4().simple()),
            "Identity",
            &Actor::Platform,
        )
        .await
        .expect("create org");
    Some((control, org.id))
}

fn token_for(org: Uuid, actor: Actor) -> NewApiToken {
    NewApiToken {
        org,
        actor,
        scopes: Scope::ALL.to_vec(),
        project: None,
        min_role: Role::Owner,
        expires_at: None,
    }
}

async fn audit_for(control: &Control, org: Uuid) -> Vec<AuditRow> {
    control
        .list_audit(&AuditFilter {
            org: Some(org),
            ..AuditFilter::default()
        })
        .await
        .expect("list audit")
}

#[tokio::test]
async fn credentials_are_hashed_revocable_expiring_and_role_bounded() {
    let Some((control, org)) = setup().await else {
        eprintln!("skipping identity credentials against Postgres");
        return;
    };
    let member = control
        .add_member(
            org,
            "subject",
            "member@example.test",
            Role::Owner,
            &Actor::Platform,
        )
        .await
        .expect("add member");
    let created = control
        .create_api_token(token_for(org, Actor::Member(member.id)), &Actor::Platform)
        .await
        .expect("create token");

    let row =
        sqlx::query("SELECT token_hash, to_jsonb(t)::text AS dump FROM api_tokens t WHERE id = $1")
            .bind(created.id)
            .fetch_one(control.pool())
            .await
            .expect("read token row");
    assert_eq!(
        row.get::<Vec<u8>, _>("token_hash"),
        Sha256::digest(created.plaintext.as_bytes()).to_vec()
    );
    assert!(!row.get::<String, _>("dump").contains(&created.plaintext));

    let principal = control
        .authenticate(&created.plaintext)
        .await
        .expect("authenticate");
    assert_eq!(principal.role, Role::Owner);
    assert_eq!(principal.org, org);
    let listed = control.list_api_tokens(org).await.expect("list tokens");
    assert!(listed[0].last_used_at.is_some());
    assert_eq!(listed[0].prefix, created.plaintext[..8]);

    let second = control
        .add_member(
            org,
            "second",
            "second@example.test",
            Role::Owner,
            &Actor::Platform,
        )
        .await
        .expect("add second owner");
    control
        .change_member_role(
            org,
            member.id,
            Role::Viewer,
            &turmeric_control::Precondition::unconditional(),
            false,
            &Actor::Platform,
        )
        .await
        .expect("demote member");
    let principal = control
        .authenticate(&created.plaintext)
        .await
        .expect("authenticate after demotion");
    assert_eq!(principal.role, Role::Viewer);
    assert!(require(&principal, Role::Viewer, Scope::ProjectsWrite, org).is_err());

    control
        .revoke_api_token(
            org,
            created.id,
            &turmeric_control::Precondition::unconditional(),
            &Actor::Platform,
        )
        .await
        .expect("revoke token");
    assert!(control.authenticate(&created.plaintext).await.is_err());

    let mut expiring = token_for(org, Actor::Member(second.id));
    expiring.expires_at = Some(Utc::now() + Duration::hours(1));
    let expiring = control
        .create_api_token(expiring, &Actor::Platform)
        .await
        .expect("create expiring token");
    assert!(control.authenticate(&expiring.plaintext).await.is_ok());
    sqlx::query("UPDATE api_tokens SET expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(expiring.id)
        .execute(control.pool())
        .await
        .expect("expire token");
    assert!(control.authenticate(&expiring.plaintext).await.is_err());

    let mut forged = created.plaintext.clone().into_bytes();
    let last = forged.len() - 1;
    forged[last] = if forged[last] == b'a' { b'b' } else { b'a' };
    assert!(
        control
            .authenticate(std::str::from_utf8(&forged).expect("ascii"))
            .await
            .is_err()
    );
    assert!(control.authenticate("not-a-token").await.is_err());

    let rows = audit_for(&control, org).await;
    for action in ["member.add", "member.role", "token.create", "token.revoke"] {
        assert!(
            rows.iter().any(|row| row.action == action),
            "missing {action}"
        );
    }
    let dump: String = sqlx::query_scalar(
        "SELECT jsonb_agg(to_jsonb(a))::text FROM audit_log a WHERE org_id = $1",
    )
    .bind(org)
    .fetch_one(control.pool())
    .await
    .expect("read audit rows");
    assert!(!dump.contains(&created.plaintext));
    assert!(!dump.contains(&expiring.plaintext));

    control
        .remove_member(
            org,
            member.id,
            &turmeric_control::Precondition::unconditional(),
            false,
            &Actor::Platform,
        )
        .await
        .expect("remove member");
    assert!(
        audit_for(&control, org)
            .await
            .iter()
            .any(|row| row.action == "member.remove")
    );
}

#[tokio::test]
async fn last_owner_protection_holds_under_concurrent_changes() {
    let Some((control, org)) = setup().await else {
        eprintln!("skipping last-owner test against Postgres");
        return;
    };
    let first = control
        .add_member(org, "a", "a@example.test", Role::Owner, &Actor::Platform)
        .await
        .expect("add first owner");
    assert!(
        control
            .remove_member(
                org,
                first.id,
                &turmeric_control::Precondition::unconditional(),
                false,
                &Actor::Platform,
            )
            .await
            .is_err(),
        "the final owner may not be removed"
    );
    assert!(
        control
            .change_member_role(
                org,
                first.id,
                Role::Admin,
                &turmeric_control::Precondition::unconditional(),
                false,
                &Actor::Platform,
            )
            .await
            .is_err(),
        "the final owner may not be demoted"
    );

    let second = control
        .add_member(org, "b", "b@example.test", Role::Owner, &Actor::Platform)
        .await
        .expect("add second owner");
    let unconditional = turmeric_control::Precondition::unconditional();
    let (demote, remove) = tokio::join!(
        control.change_member_role(
            org,
            first.id,
            Role::Member,
            &unconditional,
            false,
            &Actor::Platform,
        ),
        control.remove_member(org, second.id, &unconditional, false, &Actor::Platform,),
    );
    assert_ne!(demote.is_ok(), remove.is_ok(), "exactly one change wins");
    let owners: i64 =
        sqlx::query_scalar("SELECT count(*) FROM members WHERE org_id = $1 AND role = 'owner'")
            .bind(org)
            .fetch_one(control.pool())
            .await
            .expect("count owners");
    assert_eq!(owners, 1);
}

#[tokio::test]
async fn service_accounts_and_project_pinning_stay_in_their_org() {
    let Some((control, org)) = setup().await else {
        eprintln!("skipping service-account test against Postgres");
        return;
    };
    let account = control
        .create_service_account(org, "automation", &Actor::Platform)
        .await
        .expect("create service account");
    let created = control
        .create_api_token(
            token_for(org, Actor::ServiceAccount(account.id)),
            &Actor::Platform,
        )
        .await
        .expect("create service-account token");
    let principal = control
        .authenticate(&created.plaintext)
        .await
        .expect("authenticate");
    assert_eq!(
        principal.role,
        Role::Member,
        "service accounts cap at member"
    );
    control
        .set_service_account_disabled(
            org,
            account.id,
            true,
            &turmeric_control::Precondition::unconditional(),
            &Actor::Platform,
        )
        .await
        .expect("disable service account");
    assert!(control.authenticate(&created.plaintext).await.is_err());

    let other = control
        .create_org(
            &format!("other-{}", Uuid::new_v4().simple()),
            "Other",
            &Actor::Platform,
        )
        .await
        .expect("create second org");
    assert!(
        control
            .create_api_token(
                token_for(other.id, Actor::ServiceAccount(account.id)),
                &Actor::Platform,
            )
            .await
            .is_err(),
        "a service account cannot back a token in another org"
    );
    let project = control
        .create_project(
            NewProject {
                org_id: other.id,
                slug: "app".to_owned(),
                name: "App".to_owned(),
                ch_project_id: format!("ch-{}", Uuid::new_v4().simple()),
                origins: vec!["https://example.test".to_owned()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .expect("create project");
    let mut pinned = token_for(other.id, Actor::Platform);
    pinned.project = Some(project.project.id);
    let pinned = control
        .create_api_token(pinned, &Actor::Platform)
        .await
        .expect("create pinned token");
    let principal = control
        .authenticate(&pinned.plaintext)
        .await
        .expect("authenticate pinned");
    require_project(&principal, project.project.id).expect("pinned project");
    require_project(&principal, org).expect_err("other projects are out of reach");

    let mut cross_org = token_for(org, Actor::Platform);
    cross_org.project = Some(project.project.id);
    assert!(
        control
            .create_api_token(cross_org, &Actor::Platform)
            .await
            .is_err(),
        "a token cannot pin a project in another org"
    );
}

#[test]
fn authorization_matrix_denies_writes_and_cross_org() {
    let org = Uuid::new_v4();
    let other = Uuid::new_v4();
    let pinned = Uuid::new_v4();
    let scopes = [
        (Scope::ProjectsRead, false),
        (Scope::EventsRead, false),
        (Scope::ProjectsWrite, true),
    ];
    for role in [Role::Viewer, Role::Member, Role::Admin, Role::Owner] {
        for actor in [
            Actor::Platform,
            Actor::Member(Uuid::new_v4()),
            Actor::ServiceAccount(Uuid::new_v4()),
        ] {
            let effective = match actor {
                Actor::ServiceAccount(_) => role.min(Role::Member),
                _ => role,
            };
            for min_role in [Role::Viewer, Role::Member, Role::Admin, Role::Owner] {
                for (scope, writes) in scopes {
                    let principal =
                        Principal::single_org(org, actor.clone(), role, vec![scope], Some(pinned));
                    let allowed = effective >= min_role && !(writes && effective == Role::Viewer);
                    assert_eq!(
                        require(&principal, min_role, scope, org).is_ok(),
                        allowed,
                        "role {role:?} min {min_role:?} scope {scope:?}"
                    );
                    assert_eq!(
                        require(&principal, min_role, scope, other).is_ok(),
                        actor == Actor::Platform && allowed,
                        "only platform actors can cross orgs, retaining scope/role checks"
                    );
                }
            }
            let principal =
                Principal::single_org(org, actor.clone(), role, Scope::ALL.to_vec(), Some(pinned));
            require_project(&principal, pinned).expect("pinned project");
            assert!(require_project(&principal, other).is_err());
            let org_wide = Principal {
                project: None,
                ..principal
            };
            require_project(&org_wide, other).expect("org-wide token");
        }
    }
}

#[test]
fn multi_org_grants_and_catalog_only_are_enforced_strictly() {
    let org_a = Uuid::new_v4();
    let org_b = Uuid::new_v4();
    let org_c = Uuid::new_v4();
    let member_a = Uuid::new_v4();
    let member_b = Uuid::new_v4();

    let multi = Principal {
        org: org_a,
        actor: Actor::Member(member_a),
        role: Role::Owner,
        scopes: Scope::ALL.to_vec(),
        project: None,
        org_grants: Some(vec![
            turmeric_control::OrgGrant {
                org_id: org_a,
                actor: Actor::Member(member_a),
                role: Role::Owner,
                scopes: Scope::ALL.to_vec(),
            },
            turmeric_control::OrgGrant {
                org_id: org_b,
                actor: Actor::Member(member_b),
                role: Role::Viewer,
                scopes: vec![Scope::ProjectsRead, Scope::EventsRead],
            },
        ]),
        catalog_only: false,
        jwt_subject: Some("sub-1".into()),
        client_id: Some("meridian-exchange".into()),
        on_behalf_of: None,
    };

    assert!(require(&multi, Role::Owner, Scope::AuditRead, org_a).is_ok());
    assert!(require(&multi, Role::Viewer, Scope::EventsRead, org_b).is_ok());
    assert!(require(&multi, Role::Member, Scope::QueryWrite, org_b).is_err());
    assert!(require(&multi, Role::Viewer, Scope::ProjectsRead, org_c).is_err());
    assert_eq!(multi.actor_for_org(org_a), Actor::Member(member_a));
    assert_eq!(multi.actor_for_org(org_b), Actor::Member(member_b));
    assert!(multi.for_org(org_c).is_none());

    // Workload actor never acts as Platform.
    let workload = Principal {
        org: org_a,
        actor: Actor::Workload("agent:personal/personal/dev".into()),
        role: Role::Viewer,
        scopes: vec![Scope::ProjectsRead],
        project: None,
        org_grants: Some(vec![turmeric_control::OrgGrant {
            org_id: org_a,
            actor: Actor::Workload("agent:personal/personal/dev".into()),
            role: Role::Viewer,
            scopes: vec![Scope::ProjectsRead],
        }]),
        catalog_only: false,
        jwt_subject: Some("agent:personal/personal/dev".into()),
        client_id: None,
        on_behalf_of: Some("user-1".into()),
    };
    assert!(require(&workload, Role::Viewer, Scope::ProjectsRead, org_a).is_ok());
    assert!(require(&workload, Role::Viewer, Scope::ProjectsRead, org_b).is_err());

    // Catalog-only discovery principal is denied on every org/scope.
    let catalog = Principal {
        catalog_only: true,
        ..multi
    };
    assert!(require(&catalog, Role::Viewer, Scope::ProjectsRead, org_a).is_err());
    assert!(catalog.for_org(org_a).is_none());
}

#[test]
fn ocsf_export_has_account_and_api_activity_shapes() {
    let resource_id = Uuid::new_v4();
    let mut row = AuditRow {
        id: 1,
        at: Utc::now(),
        org: None,
        project: None,
        actor_type: "platform".to_owned(),
        actor_id: "bootstrap".to_owned(),
        action: "member.add".to_owned(),
        resource_type: "member".to_owned(),
        resource_id,
        details: serde_json::json!({ "role": "owner" }),
    };
    let account = to_ocsf(&row);
    assert_eq!(account["class_uid"], 3001);
    assert_eq!(account["category_uid"], 3);
    assert_eq!(account["activity_id"], 1);
    assert_eq!(account["actor"]["user"]["uid"], "bootstrap");
    assert_eq!(account["metadata"]["product"]["name"], "turmeric");
    assert_eq!(account["user"]["uid"], resource_id.to_string());

    row.action = "service_account.disable".to_owned();
    row.resource_type = "service_account".to_owned();
    row.details = serde_json::json!({ "disabled": true });
    assert_eq!(to_ocsf(&row)["activity_id"], 4);
    row.details = serde_json::json!({ "disabled": false });
    assert_eq!(to_ocsf(&row)["activity_id"], 2);
    row.action = "member.remove".to_owned();
    row.resource_type = "member".to_owned();
    row.details = serde_json::json!({});
    assert_eq!(to_ocsf(&row)["activity_id"], 5);
    row.action = "member.role".to_owned();
    row.details = serde_json::json!({ "role": "admin" });
    let role_change = to_ocsf(&row);
    assert_eq!(role_change["activity_id"], 99);
    assert_eq!(role_change["type_uid"], 300199);
    assert_eq!(role_change["unmapped"]["details"]["role"], "admin");

    row.action = "erasure.request".to_owned();
    row.resource_type = "erasure".to_owned();
    row.details = serde_json::json!({ "subject_kind": "person_id" });
    let erasure = to_ocsf(&row);
    assert_eq!(erasure["class_uid"], 6003);
    assert_eq!(erasure["category_uid"], 6);
    assert_eq!(erasure["activity_id"], 99);
    assert_eq!(erasure["api"]["operation"], "erasure.request");
    assert_eq!(erasure["unmapped"]["details"]["subject_kind"], "person_id");

    row.action = "token.revoke".to_owned();
    row.resource_type = "api_token".to_owned();
    row.details = serde_json::json!({});
    let mut out = Vec::new();
    export_ocsf_jsonl(&[row], &mut out).expect("export");
    let text = String::from_utf8(out).expect("utf8");
    assert!(text.ends_with('\n'));
    let api: serde_json::Value = serde_json::from_str(text.trim()).expect("json line");
    assert_eq!(api["class_uid"], 6003);
    assert_eq!(api["category_uid"], 6);
    assert_eq!(api["activity_id"], 4);
    assert_eq!(api["api"]["operation"], "token.revoke");
}

#[tokio::test]
async fn a_removed_members_token_never_authenticates_and_create_normalizes_expiry() {
    let Some((control, org)) = setup().await else {
        return;
    };
    let member = control
        .add_member(
            org,
            &format!("gone-{}", Uuid::new_v4().simple()),
            "gone@example.test",
            Role::Viewer,
            &Actor::Platform,
        )
        .await
        .expect("add member");
    let mut new = token_for(org, Actor::Member(member.id));
    new.expires_at = Some("2099-01-01T00:00:00.123456789Z".parse().unwrap());
    let created = control
        .create_api_token(new, &Actor::Platform)
        .await
        .expect("create token");
    let read = control
        .api_token(org, created.id)
        .await
        .expect("read the created token");
    assert_eq!(
        created.summary.expires_at, read.expires_at,
        "the create response and a later read name one instant"
    );
    assert_eq!(
        read.expires_at.expect("expiry").timestamp_subsec_nanos() % 1000,
        0,
        "the stored instant keeps microseconds"
    );

    control
        .remove_member(
            org,
            member.id,
            &turmeric_control::Precondition::unconditional(),
            false,
            &Actor::Platform,
        )
        .await
        .expect("remove member");
    assert!(
        control.authenticate(&created.plaintext).await.is_err(),
        "a removed member's token must not authenticate"
    );
    assert!(
        control
            .api_token(org, created.id)
            .await
            .expect("the token row remains")
            .revoked_at
            .is_some(),
        "removal revokes the member's tokens"
    );
}

#[tokio::test]
async fn workload_actor_is_recorded_in_audit_log_and_policy_bindings() {
    let Some((control, org)) = setup().await else {
        eprintln!("skipping workload actor audit test against Postgres");
        return;
    };
    let subject = "project_path:seven30/callbook:ref_type:branch:ref:main";
    let actor = Actor::Workload(subject.to_owned());
    let slug = format!("wl-{}", Uuid::new_v4().simple());
    let created = control
        .create_project(
            NewProject {
                org_id: org,
                slug: slug.clone(),
                name: "Workload Project".to_owned(),
                ch_project_id: slug,
                origins: vec!["https://app.example.test".to_owned()],
                settings: ProjectSettings::default(),
            },
            &actor,
        )
        .await
        .expect("workload actor must be allowed to audit project creation");
    let rows = audit_for(&control, org).await;
    let project_audit = rows
        .iter()
        .find(|row| row.resource_id == created.project.id && row.action == "project.create")
        .expect("project.create audit row");
    assert_eq!(project_audit.actor_type, "workload");
    assert_eq!(project_audit.actor_id, subject);

    let err = sqlx::query(
        "INSERT INTO audit_log
             (org_id, project_id, actor_type, actor_id, action, resource_type, resource_id, details)
         VALUES ($1, $2, 'invalid_actor', 'x', 'project.create', 'project', $2, '{}'::jsonb)",
    )
    .bind(org)
    .bind(created.project.id)
    .execute(control.pool())
    .await
    .expect_err("invalid audit_log actor_type must fail check constraint");
    let db_err = err.as_database_error().expect("database error");
    assert_eq!(db_err.code().as_deref(), Some("23514"));

    let member = control
        .add_member(
            org,
            &format!("wl-member-{}", Uuid::new_v4().simple()),
            "wl-member@example.test",
            Role::Member,
            &actor,
        )
        .await
        .expect("workload actor adds member");
    let policy = control
        .create_access_policy(
            created.project.id,
            serde_json::json!({
                "version": 1,
                "hidden_columns": ["events.release"],
                "hidden_keys": [],
                "data_view": [{
                    "source": "event",
                    "key": "environment",
                    "operator": "is",
                    "values": [{ "type": "string", "value": "production" }]
                }],
            }),
            &actor,
        )
        .await
        .expect("workload actor creates access policy");
    control
        .assign_access_policy(
            created.project.id,
            turmeric_query::AccessSubject::Member(member.id),
            policy.id,
            &actor,
        )
        .await
        .expect("workload actor must be allowed in access_policy_bindings");

    let binding_err = sqlx::query(
        "INSERT INTO access_policy_bindings
             (id, project_id, org_id, subject_type, subject_id, policy_id, action,
              actor_type, actor_id)
         VALUES ($1, $2, $3, 'member', $4, $5, 'unassign', 'invalid_actor', 'x')",
    )
    .bind(Uuid::new_v4())
    .bind(created.project.id)
    .bind(org)
    .bind(member.id)
    .bind(policy.id)
    .execute(control.pool())
    .await
    .expect_err("invalid access_policy_bindings actor_type must fail check constraint");
    let binding_db_err = binding_err.as_database_error().expect("database error");
    assert_eq!(binding_db_err.code().as_deref(), Some("23514"));
}
