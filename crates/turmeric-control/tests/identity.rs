use chrono::{Duration, Utc};
use sqlx::Row;
use turmeric_control::*;
use uuid::Uuid;

async fn setup() -> Option<(Control, Uuid)> {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => { assert_ne!(std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(), Ok("1"), "Postgres required"); return None; }
    };
    let c = Control::connect(&url).await.unwrap();
    c.migrate().await.unwrap();
    let org = c.create_org(&format!("identity-{}", Uuid::new_v4().simple()), "Identity").await.unwrap();
    Some((c, org.id))
}
fn new_token(org: Uuid, actor: Actor) -> NewApiToken {
    NewApiToken { org, actor, scopes: Scope::ALL.to_vec(), project: None, min_role: Role::Owner, expires_at: None }
}
#[tokio::test]
async fn credentials_are_hashed_revocable_expiring_and_live_role_bounded() {
    let Some((c, org)) = setup().await else { return; };
    let m = c.add_member(org, "subject", "test@example.test", Role::Owner, &Actor::Platform).await.unwrap();
    let t = c.create_api_token(new_token(org, Actor::Member(m.id)), &Actor::Platform).await.unwrap();
    let row = sqlx::query("SELECT token_hash, to_jsonb(t)::text AS dump FROM api_tokens t WHERE id=$1").bind(t.id).fetch_one(c.pool()).await.unwrap();
    use sha2::{Digest, Sha256};
    assert_eq!(row.get::<Vec<u8>, _>("token_hash"), Sha256::digest(t.plaintext.as_bytes()).to_vec());
    assert!(!row.get::<String, _>("dump").contains(&t.plaintext));
    let p = c.authenticate(&t.plaintext).await.unwrap();
    assert_eq!(p.role, Role::Owner);
    assert!(c.list_api_tokens(org).await.unwrap()[0].last_used_at.is_some());
    let second = c.add_member(org, "second", "second@example.test", Role::Owner, &Actor::Platform).await.unwrap();
    c.change_member_role(org, m.id, Role::Viewer, &Actor::Platform).await.unwrap();
    let p = c.authenticate(&t.plaintext).await.unwrap();
    assert_eq!(p.role, Role::Viewer);
    assert!(require(&p, Role::Viewer, Scope::ProjectsWrite, org).is_err());
    c.revoke_api_token(org, t.id, &Actor::Platform).await.unwrap();
    assert!(c.authenticate(&t.plaintext).await.is_err());
    let mut expired = new_token(org, Actor::Member(second.id));
    expired.expires_at = Some(Utc::now() + Duration::hours(1));
    let expired = c.create_api_token(expired, &Actor::Platform).await.unwrap();
    sqlx::query("UPDATE api_tokens SET expires_at=now()-interval '1 second' WHERE id=$1").bind(expired.id).execute(c.pool()).await.unwrap();
    assert!(c.authenticate(&expired.plaintext).await.is_err());
    let mut forged = t.plaintext.clone().into_bytes();
    forged[63] = if forged[63] == b'a' { b'b' } else { b'a' };
    assert!(c.authenticate(std::str::from_utf8(&forged).unwrap()).await.is_err());
    let rows = c.list_audit(&AuditFilter { org: Some(org), ..Default::default() }).await.unwrap();
    for action in ["member.add", "member.role", "token.create", "token.revoke"] { assert!(rows.iter().any(|r| r.action == action)); }
    let dump: String = sqlx::query_scalar("SELECT jsonb_agg(to_jsonb(a))::text FROM audit_log a WHERE org_id=$1").bind(org).fetch_one(c.pool()).await.unwrap();
    assert!(!dump.contains(&t.plaintext));
    assert!(!dump.contains(&expired.plaintext));
    c.remove_member(org, m.id, &Actor::Platform).await.unwrap();
    assert!(c.list_audit(&AuditFilter { org: Some(org), ..Default::default() }).await.unwrap().iter().any(|r| r.action == "member.remove"));
}
#[tokio::test]
async fn last_owner_and_concurrent_demotions() {
    let Some((c, org)) = setup().await else { return; };
    let a = c.add_member(org, "a", "a@example.test", Role::Owner, &Actor::Platform).await.unwrap();
    assert!(c.remove_member(org, a.id, &Actor::Platform).await.is_err());
    assert!(c.change_member_role(org, a.id, Role::Admin, &Actor::Platform).await.is_err());
    let b = c.add_member(org, "b", "b@example.test", Role::Owner, &Actor::Platform).await.unwrap();
    let actor = Actor::Platform;
    let (one, two) = tokio::join!(c.change_member_role(org, a.id, Role::Member, &actor), c.remove_member(org, b.id, &actor));
    assert_ne!(one.is_ok(), two.is_ok());
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM members WHERE org_id=$1 AND role='owner'").bind(org).fetch_one(c.pool()).await.unwrap();
    assert_eq!(count, 1);
}
#[tokio::test]
async fn service_accounts_and_project_tenancy() {
    let Some((c, org)) = setup().await else { return; };
    let s = c.create_service_account(org, "automation", &Actor::Platform).await.unwrap();
    let t = c.create_api_token(new_token(org, Actor::ServiceAccount(s.id)), &Actor::Platform).await.unwrap();
    assert_eq!(c.authenticate(&t.plaintext).await.unwrap().role, Role::Member);
    c.disable_service_account(org, s.id, true, &Actor::Platform).await.unwrap();
    assert!(c.authenticate(&t.plaintext).await.is_err());
    let other = c.create_org(&format!("other-{}", Uuid::new_v4().simple()), "Other").await.unwrap();
    assert!(c.create_api_token(new_token(other.id, Actor::ServiceAccount(s.id)), &Actor::Platform).await.is_err());
    let project = c.create_project(NewProject { org_id: other.id, slug: "app".into(), name: "App".into(), ch_project_id: format!("ch-{}", Uuid::new_v4().simple()), origins: vec!["https://example.test".into()], settings: ProjectSettings::default() }).await.unwrap();
    let mut new = new_token(org, Actor::Platform);
    new.project = Some(project.project.id);
    assert!(c.create_api_token(new, &Actor::Platform).await.is_err());
}
#[test]
fn authorization_matrix() {
    let org = Uuid::new_v4();
    let other = Uuid::new_v4();
    for role in [Role::Viewer, Role::Member, Role::Admin, Role::Owner] {
        for actor in [Actor::Platform, Actor::Member(Uuid::new_v4()), Actor::ServiceAccount(Uuid::new_v4())] {
            for min in [Role::Viewer, Role::Member, Role::Admin, Role::Owner] {
                let p = Principal { org, actor: actor.clone(), role, scopes: vec![Scope::ProjectsRead, Scope::ProjectsWrite], project: Some(other) };
                let effective = if matches!(actor, Actor::ServiceAccount(_)) { role.min(Role::Member) } else { role };
                assert_eq!(require(&p, min, Scope::ProjectsRead, org).is_ok(), effective >= min);
                assert_eq!(require(&p, min, Scope::ProjectsWrite, org).is_ok(), effective >= min && effective > Role::Viewer);
                assert!(require(&p, min, Scope::ProjectsRead, other).is_err());
                assert!(require(&p, min, Scope::EventsRead, org).is_err());
                assert!(require_project(&p, other).is_ok());
                assert!(require_project(&p, org).is_err());
            }
        }
    }
}
#[test]
fn ocsf_export_has_account_and_api_shapes() {
    let mut row = AuditRow { id: 1, at: Utc::now(), org: None, project: None, actor_type: "platform".into(), actor_id: "bootstrap".into(), action: "member.add".into(), resource_type: "member".into(), resource_id: Uuid::new_v4(), details: serde_json::json!({"role":"owner"}) };
    let account = to_ocsf(&row);
    assert_eq!(account["class_uid"], 3001);
    assert_eq!(account["activity_id"], 1);
    assert_eq!(account["actor"]["user"]["uid"], "bootstrap");
    assert_eq!(account["metadata"]["product"]["name"], "turmeric");
    assert_eq!(account["user"]["uid"], row.resource_id.to_string());
    row.action = "token.revoke".into(); row.resource_type = "api_token".into();
    let mut out = Vec::new();
    export_ocsf_jsonl(&[row], &mut out).unwrap();
    let text = String::from_utf8(out).unwrap();
    assert!(text.ends_with('\n'));
    let api: serde_json::Value = serde_json::from_str(text.trim()).unwrap();
    assert_eq!(api["class_uid"], 6003);
    assert_eq!(api["activity_id"], 4);
    assert_eq!(api["api"]["operation"], "token.revoke");
}
