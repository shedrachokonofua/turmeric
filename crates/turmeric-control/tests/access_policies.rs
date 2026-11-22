//! Access policy storage, assignment and effective resolution against real
//! Postgres (spec §10, §11). Tests skip without `TURMERIC_DATABASE_URL`;
//! `TURMERIC_REQUIRE_SERVICES=1` makes that a failure.

use serde_json::{Value, json};
use turmeric_control::{
    Actor, Control, Error, NewApiToken, NewProject, Precondition, Principal, ProjectSettings, Role,
    Scope,
};
use turmeric_query::{AccessSubject, ColumnSelector, EffectiveScope, KeySelector};
use uuid::Uuid;

async fn control() -> Option<Control> {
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
    Some(control)
}

struct Fixture {
    control: Control,
    org: Uuid,
    other_org: Uuid,
    project: Uuid,
    other_project: Uuid,
    foreign_project: Uuid,
    member: Uuid,
    second_member: Uuid,
    foreign_member: Uuid,
    service_account: Uuid,
    member_token: String,
    service_token: String,
}

fn token_for(org: Uuid, actor: Actor, project: Option<Uuid>) -> NewApiToken {
    NewApiToken {
        org,
        actor,
        scopes: vec![Scope::EventsRead, Scope::QueryRead, Scope::ProjectsRead],
        project,
        min_role: Role::Owner,
        expires_at: None,
    }
}

async fn make_project(control: &Control, org: Uuid, suffix: &str) -> Uuid {
    control
        .create_project(
            NewProject {
                org_id: org,
                slug: format!("app-{suffix}"),
                name: format!("App {suffix}"),
                ch_project_id: format!("ch_{suffix}"),
                origins: vec!["https://example.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .expect("create project")
        .project
        .id
}

async fn fixture() -> Option<Fixture> {
    let control = control().await?;
    let suffix = Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("org-{suffix}"), "Access org", &Actor::Platform)
        .await
        .expect("create org")
        .id;
    let other_org = control
        .create_org(&format!("other-{suffix}"), "Other org", &Actor::Platform)
        .await
        .expect("create other org")
        .id;
    let project = make_project(&control, org, &suffix[..20]).await;
    let other_project = make_project(&control, org, &suffix[20..]).await;
    let foreign_project =
        make_project(&control, other_org, &format!("foreign-{}", &suffix[..12])).await;
    let member = control
        .add_member(
            org,
            &format!("member-{suffix}"),
            "member@example.test",
            Role::Owner,
            &Actor::Platform,
        )
        .await
        .expect("add member")
        .id;
    let second_member = control
        .add_member(
            org,
            &format!("second-{suffix}"),
            "second@example.test",
            Role::Admin,
            &Actor::Platform,
        )
        .await
        .expect("add second member")
        .id;
    let foreign_member = control
        .add_member(
            other_org,
            &format!("foreign-{suffix}"),
            "foreign@example.test",
            Role::Owner,
            &Actor::Platform,
        )
        .await
        .expect("add foreign member")
        .id;
    let service_account = control
        .create_service_account(org, "reader", &Actor::Platform)
        .await
        .expect("create service account")
        .id;
    let member_token = control
        .create_api_token(
            token_for(org, Actor::Member(member), None),
            &Actor::Platform,
        )
        .await
        .expect("member token")
        .plaintext;
    let service_token = control
        .create_api_token(
            token_for(org, Actor::ServiceAccount(service_account), None),
            &Actor::Platform,
        )
        .await
        .expect("service token")
        .plaintext;
    Some(Fixture {
        control,
        org,
        other_org,
        project,
        other_project,
        foreign_project,
        member,
        second_member,
        foreign_member,
        service_account,
        member_token,
        service_token,
    })
}

fn policy(columns: &[&str], keys: &[&str], predicates: Value) -> Value {
    json!({
        "version": 1,
        "hidden_columns": columns,
        "hidden_keys": keys,
        "data_view": predicates,
    })
}

fn event_is(key: &str, value: &str) -> Value {
    json!({
        "source": "event",
        "key": key,
        "operator": "is",
        "values": [{"type": "string", "value": value}]
    })
}

fn person_is(key: &str, value: &str) -> Value {
    json!({
        "source": "person",
        "key": key,
        "operator": "is",
        "values": [{"type": "string", "value": value}]
    })
}

#[tokio::test]
async fn empty_assignments_are_unrestricted_only_within_authorized_projects() {
    let Some(f) = fixture().await else {
        eprintln!("skipping access policy empty-assignment test");
        return;
    };
    let principal = f
        .control
        .authenticate(&f.member_token)
        .await
        .expect("authenticate member token");
    assert_eq!(principal.role, Role::Owner);

    let first = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve first project");
    assert!(first.is_unrestricted());
    assert_eq!(first.project_id, f.project);
    assert_eq!(first.subject, AccessSubject::Member(f.member));
    assert!(first.policies.is_empty());
    assert!(first.predicates().is_empty());

    let second = f
        .control
        .resolve_effective_access(&principal, f.other_project)
        .await
        .expect("resolve second project");
    assert!(second.is_unrestricted());
    assert_ne!(first.authority, second.authority);

    assert!(matches!(
        f.control
            .resolve_effective_access(&principal, f.foreign_project)
            .await,
        Err(Error::NotFound("project"))
    ));

    let pinned = f
        .control
        .create_api_token(
            token_for(f.org, Actor::Member(f.member), Some(f.project)),
            &Actor::Platform,
        )
        .await
        .expect("pinned token");
    let pinned = f
        .control
        .authenticate(&pinned.plaintext)
        .await
        .expect("authenticate pinned token");
    assert!(matches!(
        f.control
            .resolve_effective_access(&pinned, f.other_project)
            .await,
        Err(Error::Unauthorized)
    ));

    let service = f
        .control
        .authenticate(&f.service_token)
        .await
        .expect("authenticate service token");
    let service_access = f
        .control
        .resolve_effective_access(&service, f.project)
        .await
        .expect("resolve service account");
    assert!(service_access.is_unrestricted());
    assert_eq!(
        service_access.subject,
        AccessSubject::ServiceAccount(f.service_account)
    );

    let service_policy = f
        .control
        .create_access_policy(
            f.project,
            policy(
                &["events.release"],
                &[],
                json!([event_is("environment", "production")]),
            ),
            &Actor::Platform,
        )
        .await
        .expect("create service policy");
    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::ServiceAccount(f.service_account),
            service_policy.id,
            &Actor::Platform,
        )
        .await
        .expect("assign service policy");
    let service = f
        .control
        .authenticate(&f.service_token)
        .await
        .expect("the same service token still authenticates");
    let service_restricted = f
        .control
        .resolve_effective_access(&service, f.project)
        .await
        .expect("resolve restricted service account");
    assert!(!service_restricted.is_unrestricted());
    assert_eq!(service_restricted.policies[0].version, 1);

    let platform = Principal {
        org: f.org,
        actor: Actor::Platform,
        role: Role::Owner,
        scopes: vec![Scope::EventsRead],
        project: None,
    };
    assert!(matches!(
        f.control
            .resolve_effective_access(&platform, f.project)
            .await,
        Err(Error::Unauthorized)
    ));

    eprintln!(
        "empty assignments: member={:?} service={:?}",
        first.authority, service_access.authority
    );
}

#[tokio::test]
async fn two_policies_intersect_predicates_and_union_hidden_selectors() {
    let Some(f) = fixture().await else {
        eprintln!("skipping access policy intersection test");
        return;
    };
    let principal = f
        .control
        .authenticate(&f.member_token)
        .await
        .expect("authenticate member token");
    let event_key = format!("email-{}", Uuid::new_v4().simple());
    let person_key = format!("secret-{}", Uuid::new_v4().simple());
    let event_selector = format!("event.{event_key}");
    let person_selector = format!("person.{person_key}");
    let first = f
        .control
        .create_access_policy(
            f.project,
            policy(
                &["events.release"],
                &[event_selector.as_str()],
                json!([event_is("environment", "production")]),
            ),
            &Actor::Platform,
        )
        .await
        .expect("create first policy");
    let second = f
        .control
        .create_access_policy(
            f.project,
            policy(
                &["events.trace_id"],
                &[person_selector.as_str(), event_selector.as_str()],
                json!([person_is("plan", "enterprise")]),
            ),
            &Actor::Platform,
        )
        .await
        .expect("create second policy");

    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            first.id,
            &Actor::Platform,
        )
        .await
        .expect("assign first");
    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            second.id,
            &Actor::Platform,
        )
        .await
        .expect("assign second");

    let access = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve restricted member");
    assert!(!access.is_unrestricted());
    let EffectiveScope::Restricted(restrictions) = &access.scope else {
        panic!("assigned subject must be restricted")
    };
    assert_eq!(restrictions.predicates.len(), 2);
    assert_eq!(
        restrictions.hidden_columns,
        [ColumnSelector::EventsRelease, ColumnSelector::EventsTraceId]
    );
    assert_eq!(
        restrictions.hidden_keys,
        [
            KeySelector::Event(event_key.clone()),
            KeySelector::Person(person_key.clone())
        ]
    );
    assert_eq!(access.policies.len(), 2);
    assert!(access.policies.iter().all(|policy| policy.version == 1));
    assert!(access.authority.revision >= 2);
    eprintln!(
        "intersection: authority={:?} policies={:?} predicates={} columns={:?} keys={:?}",
        access.authority,
        access
            .policies
            .iter()
            .map(|policy| (policy.policy_id, policy.version))
            .collect::<Vec<_>>(),
        restrictions.predicates.len(),
        restrictions.hidden_columns,
        restrictions.hidden_keys
    );
}

#[tokio::test]
async fn updates_and_unassignment_change_authority_without_reminting() {
    let Some(f) = fixture().await else {
        eprintln!("skipping access policy update test");
        return;
    };
    let principal = f
        .control
        .authenticate(&f.member_token)
        .await
        .expect("authenticate member token");
    let before = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve before binding");
    assert!(before.is_unrestricted());

    let created = f
        .control
        .create_access_policy(
            f.project,
            policy(
                &["events.release"],
                &[],
                json!([event_is("environment", "production")]),
            ),
            &Actor::Platform,
        )
        .await
        .expect("create policy");
    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("assign policy");
    let first = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve after binding");
    assert_eq!(first.policies[0].version, 1);
    assert_ne!(first.authority, before.authority);

    let updated = f
        .control
        .update_access_policy(
            f.project,
            created.id,
            policy(
                &["events.trace_id"],
                &[],
                json!([event_is("environment", "staging")]),
            ),
            &Actor::Platform,
        )
        .await
        .expect("update policy");
    assert_eq!(updated.version, 2);
    let principal = f
        .control
        .authenticate(&f.member_token)
        .await
        .expect("the same token still authenticates");
    let second = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve after policy update");
    assert_eq!(second.policies[0].version, 2);
    assert_ne!(second.authority, first.authority);

    let unchanged = f
        .control
        .update_access_policy(
            f.project,
            created.id,
            policy(
                &["events.trace_id"],
                &[],
                json!([event_is("environment", "staging")]),
            ),
            &Actor::Platform,
        )
        .await
        .expect("identical update");
    assert_eq!(unchanged.version, 2);
    let repeated = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve after identical update");
    assert_eq!(repeated.authority, second.authority);

    f.control
        .unassign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("unassign policy");
    let after = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve after unassignment");
    assert!(after.is_unrestricted());
    assert_ne!(after.authority, before.authority);

    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("reassign policy");
    let reassigned = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve after reassignment");
    assert!(!reassigned.is_unrestricted());
    assert_ne!(reassigned.authority, first.authority);

    eprintln!(
        "authority lifecycle: empty={:?} bound={:?} updated={:?} empty-again={:?} rebound={:?}",
        before.authority, first.authority, second.authority, after.authority, reassigned.authority
    );
}

#[tokio::test]
async fn assignment_is_idempotent_and_order_does_not_change_semantics() {
    let Some(f) = fixture().await else {
        eprintln!("skipping access policy idempotence test");
        return;
    };
    let principal = f
        .control
        .authenticate(&f.member_token)
        .await
        .expect("authenticate member token");
    let first = f
        .control
        .create_access_policy(
            f.project,
            policy(
                &["events.release"],
                &["event.email"],
                json!([event_is("environment", "production")]),
            ),
            &Actor::Platform,
        )
        .await
        .expect("create first policy");
    let second = f
        .control
        .create_access_policy(
            f.project,
            policy(
                &["events.trace_id"],
                &["person.secret"],
                json!([person_is("plan", "enterprise")]),
            ),
            &Actor::Platform,
        )
        .await
        .expect("create second policy");

    let assigned = f
        .control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            first.id,
            &Actor::Platform,
        )
        .await
        .expect("assign first");
    let repeated = f
        .control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            first.id,
            &Actor::Platform,
        )
        .await
        .expect("repeat assignment");
    assert_eq!(assigned.id, repeated.id);
    assert_eq!(assigned.sequence, repeated.sequence);
    let after_first = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve after first assignment");

    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            second.id,
            &Actor::Platform,
        )
        .await
        .expect("assign second");
    let forward = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve forward order");
    assert!(forward.authority.revision > after_first.authority.revision);

    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.second_member),
            second.id,
            &Actor::Platform,
        )
        .await
        .expect("assign second to second member");
    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.second_member),
            first.id,
            &Actor::Platform,
        )
        .await
        .expect("assign first to second member");
    let token = f
        .control
        .create_api_token(
            token_for(f.org, Actor::Member(f.second_member), None),
            &Actor::Platform,
        )
        .await
        .expect("second member token");
    let second_principal = f
        .control
        .authenticate(&token.plaintext)
        .await
        .expect("authenticate second member");
    assert_eq!(second_principal.role, Role::Admin);
    let reverse = f
        .control
        .resolve_effective_access(&second_principal, f.project)
        .await
        .expect("resolve reverse order");
    assert_eq!(forward.scope, reverse.scope);
    assert_eq!(
        forward
            .policies
            .iter()
            .map(|policy| (policy.policy_id, policy.version))
            .collect::<Vec<_>>(),
        reverse
            .policies
            .iter()
            .map(|policy| (policy.policy_id, policy.version))
            .collect::<Vec<_>>()
    );

    let unassigned = f
        .control
        .unassign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            first.id,
            &Actor::Platform,
        )
        .await
        .expect("unassign first");
    let unassigned_again = f
        .control
        .unassign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            first.id,
            &Actor::Platform,
        )
        .await
        .expect("repeat unassignment");
    assert_eq!(unassigned.id, unassigned_again.id);
    assert_eq!(unassigned.sequence, unassigned_again.sequence);
    let after_unassign = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve after unassignment");
    f.control
        .unassign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            first.id,
            &Actor::Platform,
        )
        .await
        .expect("repeat unassignment again");
    let after_repeat = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve after repeated unassignment");
    assert_eq!(after_unassign.authority, after_repeat.authority);

    eprintln!(
        "idempotence: forward={:?} reverse={:?}",
        forward.authority, reverse.authority
    );
}

#[tokio::test]
async fn cross_tenant_references_cannot_persist() {
    let Some(f) = fixture().await else {
        eprintln!("skipping access policy tenant test");
        return;
    };
    let local = f
        .control
        .create_access_policy(
            f.project,
            policy(&["events.release"], &[], json!([])),
            &Actor::Platform,
        )
        .await
        .expect("create local policy");
    let other = f
        .control
        .create_access_policy(
            f.other_project,
            policy(&["events.trace_id"], &[], json!([])),
            &Actor::Platform,
        )
        .await
        .expect("create other project policy");
    let foreign = f
        .control
        .create_access_policy(
            f.foreign_project,
            policy(&["events.release"], &[], json!([])),
            &Actor::Platform,
        )
        .await
        .expect("create foreign policy");

    let audit_before_assign: i64 =
        sqlx::query_scalar("SELECT count(*) FROM audit_log WHERE org_id = $1")
            .bind(f.org)
            .fetch_one(f.control.pool())
            .await
            .expect("count audit before failed assignments");
    assert!(matches!(
        f.control
            .assign_access_policy(
                f.project,
                AccessSubject::Member(f.foreign_member),
                local.id,
                &Actor::Platform,
            )
            .await,
        Err(Error::NotFound("member"))
    ));
    assert!(matches!(
        f.control
            .assign_access_policy(
                f.project,
                AccessSubject::Member(f.member),
                other.id,
                &Actor::Platform,
            )
            .await,
        Err(Error::NotFound("access policy"))
    ));
    assert!(matches!(
        f.control
            .assign_access_policy(
                f.project,
                AccessSubject::ServiceAccount(f.service_account),
                foreign.id,
                &Actor::Platform,
            )
            .await,
        Err(Error::NotFound("access policy"))
    ));
    let audit_after_assign: i64 =
        sqlx::query_scalar("SELECT count(*) FROM audit_log WHERE org_id = $1")
            .bind(f.org)
            .fetch_one(f.control.pool())
            .await
            .expect("count audit after failed assignments");
    assert_eq!(audit_before_assign, audit_after_assign);

    let before: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM access_policy_bindings WHERE project_id = $1 AND policy_id = $2",
    )
    .bind(f.project)
    .bind(local.id)
    .fetch_one(f.control.pool())
    .await
    .expect("count bindings");
    let mismatched_org = sqlx::query(
        "INSERT INTO access_policy_bindings
             (id, project_id, org_id, subject_type, subject_id, policy_id, action,
              actor_type, actor_id)
         VALUES ($1, $2, $3, 'member', $4, $5, 'assign', 'platform', 'bootstrap')",
    )
    .bind(Uuid::new_v4())
    .bind(f.project)
    .bind(f.other_org)
    .bind(f.foreign_member)
    .bind(local.id)
    .execute(f.control.pool())
    .await
    .expect_err("project/org mismatch must fail");
    assert!(
        matches!(&mismatched_org, sqlx::Error::Database(database)
            if database.code().as_deref() == Some("23503")),
        "{mismatched_org}"
    );

    let mismatched_subject = sqlx::query(
        "INSERT INTO access_policy_bindings
             (id, project_id, org_id, subject_type, subject_id, policy_id, action,
              actor_type, actor_id)
         VALUES ($1, $2, $3, 'member', $4, $5, 'assign', 'platform', 'bootstrap')",
    )
    .bind(Uuid::new_v4())
    .bind(f.project)
    .bind(f.org)
    .bind(f.foreign_member)
    .bind(local.id)
    .execute(f.control.pool())
    .await
    .expect_err("cross-org subject must fail");
    assert!(
        matches!(&mismatched_subject, sqlx::Error::Database(database)
            if database.code().as_deref() == Some("23514")),
        "{mismatched_subject}"
    );

    let mismatched_policy = sqlx::query(
        "INSERT INTO access_policy_bindings
             (id, project_id, org_id, subject_type, subject_id, policy_id, action,
              actor_type, actor_id)
         VALUES ($1, $2, $3, 'member', $4, $5, 'assign', 'platform', 'bootstrap')",
    )
    .bind(Uuid::new_v4())
    .bind(f.project)
    .bind(f.org)
    .bind(f.member)
    .bind(other.id)
    .execute(f.control.pool())
    .await
    .expect_err("cross-project policy must fail");
    assert!(
        matches!(&mismatched_policy, sqlx::Error::Database(database)
            if database.code().as_deref() == Some("23503")),
        "{mismatched_policy}"
    );
    let after: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM access_policy_bindings WHERE project_id = $1 AND policy_id = $2",
    )
    .bind(f.project)
    .bind(local.id)
    .fetch_one(f.control.pool())
    .await
    .expect("count bindings");
    assert_eq!(before, after);

    let audit_before: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_log WHERE org_id = $1")
        .bind(f.org)
        .fetch_one(f.control.pool())
        .await
        .expect("count audit");
    assert!(matches!(
        f.control
            .create_access_policy(
                f.project,
                policy(&["events.project_id"], &[], json!([])),
                &Actor::Platform,
            )
            .await,
        Err(Error::Invalid(_))
    ));
    let audit_after: i64 = sqlx::query_scalar("SELECT count(*) FROM audit_log WHERE org_id = $1")
        .bind(f.org)
        .fetch_one(f.control.pool())
        .await
        .expect("count audit");
    assert_eq!(audit_before, audit_after);
}

#[tokio::test]
async fn deleting_an_assigned_policy_fails_closed_and_unassignment_restores() {
    let Some(f) = fixture().await else {
        eprintln!("skipping access policy deletion test");
        return;
    };
    let principal = f
        .control
        .authenticate(&f.member_token)
        .await
        .expect("authenticate member token");
    let before = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve before");
    let created = f
        .control
        .create_access_policy(
            f.project,
            policy(
                &["events.release"],
                &["event.email"],
                json!([event_is("environment", "production")]),
            ),
            &Actor::Platform,
        )
        .await
        .expect("create policy");
    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("assign policy");

    let deleted = f
        .control
        .delete_access_policy(f.project, created.id, &Actor::Platform)
        .await
        .expect("delete policy");
    assert!(deleted.deleted);
    assert_eq!(deleted.version, 2);
    assert!(deleted.document.is_none());
    assert!(
        !f.control
            .list_access_policies(f.project)
            .await
            .expect("list policies")
            .iter()
            .any(|policy| policy.id == created.id)
    );
    assert!(matches!(
        f.control
            .resolve_effective_access(&principal, f.project)
            .await,
        Err(Error::AccessUnavailable(_))
    ));
    assert!(matches!(
        f.control
            .assign_access_policy(
                f.project,
                AccessSubject::Member(f.member),
                created.id,
                &Actor::Platform,
            )
            .await,
        Err(Error::Conflict(_))
    ));
    let deleted_again = f
        .control
        .delete_access_policy(f.project, created.id, &Actor::Platform)
        .await
        .expect("repeat delete");
    assert_eq!(deleted_again.version, 2);

    f.control
        .unassign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("unassign deleted policy");
    let after = f
        .control
        .resolve_effective_access(&principal, f.project)
        .await
        .expect("resolve after unassignment");
    assert!(after.is_unrestricted());
    assert_ne!(after.authority, before.authority);
    eprintln!(
        "deletion: deleted_version={} after={:?}",
        deleted.version, after.authority
    );
}

#[tokio::test]
async fn missing_or_corrupt_policy_versions_fail_closed() {
    let Some(f) = fixture().await else {
        eprintln!("skipping access policy corruption test");
        return;
    };
    let principal = f
        .control
        .authenticate(&f.member_token)
        .await
        .expect("authenticate member token");
    let created = f
        .control
        .create_access_policy(
            f.project,
            policy(&["events.release"], &[], json!([])),
            &Actor::Platform,
        )
        .await
        .expect("create policy");
    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("assign policy");

    sqlx::query(
        "INSERT INTO access_policy_versions (policy_id, version, document, deleted)
         VALUES ($1, 2, $2, false)",
    )
    .bind(created.id)
    .bind(json!({
        "version": 1,
        "data_view": [{
            "source": "event",
            "key": "environment",
            "operator": "contains",
            "values": [{"type": "number", "value": 1}]
        }]
    }))
    .execute(f.control.pool())
    .await
    .expect("insert corrupt version");
    assert!(matches!(
        f.control
            .resolve_effective_access(&principal, f.project)
            .await,
        Err(Error::AccessUnavailable(_))
    ));
    assert!(matches!(
        f.control.access_policy(f.project, created.id).await,
        Err(Error::AccessUnavailable(_))
    ));

    let second = f
        .control
        .create_access_policy(
            f.project,
            policy(&["events.release"], &[], json!([])),
            &Actor::Platform,
        )
        .await
        .expect("create second policy");
    sqlx::query("DELETE FROM access_policy_versions WHERE policy_id = $1")
        .bind(second.id)
        .execute(f.control.pool())
        .await
        .expect_err("append-only trigger refuses deleting a version");
    let empty = Uuid::new_v4();
    sqlx::query("INSERT INTO access_policies (id, project_id) VALUES ($1, $2)")
        .bind(empty)
        .bind(f.project)
        .execute(f.control.pool())
        .await
        .expect("insert policy identity without a version");
    assert!(matches!(
        f.control.list_access_policies(f.project).await,
        Err(Error::AccessUnavailable(_))
    ));
    let token = f
        .control
        .create_api_token(
            token_for(f.org, Actor::Member(f.second_member), None),
            &Actor::Platform,
        )
        .await
        .expect("second token");
    let second_principal = f
        .control
        .authenticate(&token.plaintext)
        .await
        .expect("authenticate second member");
    sqlx::query(
        "INSERT INTO access_policy_bindings
             (id, project_id, org_id, subject_type, subject_id, policy_id, action,
              actor_type, actor_id)
         VALUES ($1, $2, $3, 'member', $4, $5, 'assign', 'platform', 'bootstrap')",
    )
    .bind(Uuid::new_v4())
    .bind(f.project)
    .bind(f.org)
    .bind(f.second_member)
    .bind(empty)
    .execute(f.control.pool())
    .await
    .expect("insert dangling binding");
    assert!(matches!(
        f.control
            .resolve_effective_access(&second_principal, f.project)
            .await,
        Err(Error::AccessUnavailable(_))
    ));
    assert!(matches!(
        f.control.access_policy(f.project, empty).await,
        Err(Error::AccessUnavailable(_))
    ));
}

#[tokio::test]
async fn changes_and_redacted_audit_commit_together() {
    let Some(f) = fixture().await else {
        eprintln!("skipping access policy audit test");
        return;
    };
    let marker = Uuid::new_v4().simple().to_string();
    let key = format!("secret-{marker}");
    let value = format!("internal-{marker}");
    let selector = format!("event.{key}");
    let created = f
        .control
        .create_access_policy(
            f.project,
            policy(
                &["events.release"],
                &[selector.as_str()],
                json!([event_is("environment", &value)]),
            ),
            &Actor::Platform,
        )
        .await
        .expect("create policy");
    f.control
        .update_access_policy(
            f.project,
            created.id,
            policy(
                &["events.trace_id"],
                &[selector.as_str()],
                json!([event_is("environment", &value)]),
            ),
            &Actor::Platform,
        )
        .await
        .expect("update policy");
    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("assign policy");
    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("repeat assignment is a no-op");
    f.control
        .unassign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("unassign policy");
    f.control
        .unassign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("repeat unassignment is a no-op");
    f.control
        .delete_access_policy(f.project, created.id, &Actor::Platform)
        .await
        .expect("delete policy");
    f.control
        .delete_access_policy(f.project, created.id, &Actor::Platform)
        .await
        .expect("repeat delete is a no-op");

    let rows = f
        .control
        .list_audit(&turmeric_control::AuditFilter {
            org: Some(f.org),
            ..Default::default()
        })
        .await
        .expect("list audit");
    for (action, expected) in [
        ("access_policy.create", 1),
        ("access_policy.update", 1),
        ("access_policy.assign", 1),
        ("access_policy.unassign", 1),
        ("access_policy.delete", 1),
    ] {
        assert_eq!(
            rows.iter().filter(|row| row.action == action).count(),
            expected,
            "{action} audit count"
        );
    }
    assert!(
        rows.iter().any(|row| row.action == "access_policy.assign"
            && row.resource_type == "access_policy_binding")
    );

    let dump: String = sqlx::query_scalar(
        "SELECT COALESCE(jsonb_agg(to_jsonb(a))::text, '[]') FROM audit_log a WHERE org_id = $1",
    )
    .bind(f.org)
    .fetch_one(f.control.pool())
    .await
    .expect("dump audit");
    for secret in [&key, &value] {
        assert!(
            !dump.contains(secret),
            "audit must not contain policy content {secret:?}: {dump}"
        );
    }
    assert!(!dump.contains("\"document\""));

    let versions: i64 =
        sqlx::query_scalar("SELECT count(*) FROM access_policy_versions WHERE policy_id = $1")
            .bind(created.id)
            .fetch_one(f.control.pool())
            .await
            .expect("count versions");
    assert_eq!(versions, 3, "create, update and tombstone versions");
}

#[tokio::test]
async fn removing_a_member_keeps_history_but_cannot_resolve_it() {
    let Some(f) = fixture().await else {
        eprintln!("skipping access policy member removal test");
        return;
    };
    let token = f
        .control
        .create_api_token(
            token_for(f.org, Actor::Member(f.second_member), None),
            &Actor::Platform,
        )
        .await
        .expect("second member token");
    let created = f
        .control
        .create_access_policy(
            f.project,
            policy(&["events.release"], &[], json!([])),
            &Actor::Platform,
        )
        .await
        .expect("create policy");
    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.second_member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("assign policy");
    f.control
        .remove_member(
            f.org,
            f.second_member,
            &Precondition::unconditional(),
            false,
            &Actor::Platform,
        )
        .await
        .expect("remove member with binding history");
    assert!(f.control.authenticate(&token.plaintext).await.is_err());

    let bindings = f
        .control
        .access_policy_bindings(f.project, AccessSubject::Member(f.second_member))
        .await
        .expect("binding history remains");
    assert_eq!(bindings.len(), 1);
    assert!(bindings[0].active);

    let orphan = Principal {
        org: f.org,
        actor: Actor::Member(f.second_member),
        role: Role::Member,
        scopes: vec![Scope::EventsRead],
        project: None,
    };
    assert!(matches!(
        f.control.resolve_effective_access(&orphan, f.project).await,
        Err(Error::NotFound("member"))
    ));
    assert!(
        matches!(
            f.control
                .assign_access_policy(
                    f.project,
                    AccessSubject::Member(f.second_member),
                    created.id,
                    &Actor::Platform,
                )
                .await,
            Err(Error::NotFound("member"))
        ),
        "a removed member must not accept a new assignment"
    );
    let bindings = f
        .control
        .access_policy_bindings(f.project, AccessSubject::Member(f.second_member))
        .await
        .expect("binding history is unchanged");
    assert_eq!(bindings.len(), 1);
}

#[tokio::test]
async fn migrations_repeat_preserve_rows_and_checksums() {
    let Some(f) = fixture().await else {
        eprintln!("skipping access policy migration test");
        return;
    };
    let created = f
        .control
        .create_access_policy(
            f.project,
            policy(&["events.release"], &[], json!([])),
            &Actor::Platform,
        )
        .await
        .expect("create policy");
    f.control
        .assign_access_policy(
            f.project,
            AccessSubject::Member(f.member),
            created.id,
            &Actor::Platform,
        )
        .await
        .expect("assign policy");
    let before: Vec<(i64, String, String)> =
        sqlx::query_as("SELECT version, name, checksum FROM schema_migrations ORDER BY version")
            .fetch_all(f.control.pool())
            .await
            .expect("read migration records");
    assert!(
        before
            .iter()
            .any(|(version, name, _)| { *version == 8 && name == "008_access_policies.sql" })
    );

    f.control.migrate().await.expect("repeat migrate");
    f.control.migrate().await.expect("second repeat migrate");
    let after: Vec<(i64, String, String)> =
        sqlx::query_as("SELECT version, name, checksum FROM schema_migrations ORDER BY version")
            .fetch_all(f.control.pool())
            .await
            .expect("re-read migration records");
    assert_eq!(before, after);
    let policies = f
        .control
        .list_access_policies(f.project)
        .await
        .expect("policies survive migration");
    assert!(policies.iter().any(|policy| policy.id == created.id));
    let bindings: i64 =
        sqlx::query_scalar("SELECT count(*) FROM access_policy_bindings WHERE policy_id = $1")
            .bind(created.id)
            .fetch_one(f.control.pool())
            .await
            .expect("bindings survive migration");
    assert_eq!(bindings, 1);

    sqlx::query("UPDATE access_policy_versions SET deleted = true WHERE policy_id = $1")
        .bind(created.id)
        .execute(f.control.pool())
        .await
        .expect_err("versions are append-only");
    sqlx::query("DELETE FROM access_policy_bindings WHERE policy_id = $1")
        .bind(created.id)
        .execute(f.control.pool())
        .await
        .expect_err("bindings are append-only");
}
