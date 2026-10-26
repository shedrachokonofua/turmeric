use turmeric_api::AppState;
use turmeric_control::{Actor, Control, NewApiToken, NewProject, ProjectSettings, Role, Scope};

pub async fn control() -> Option<Control> {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert_ne!(std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(), Ok("1"));
            return None;
        }
    };
    let control = Control::connect(&url).await.unwrap();
    control.migrate().await.unwrap();
    Some(control)
}

pub async fn state(
    clickhouse: clickhouse::Client,
    objects: Option<turmeric_objects::Storage>,
    kek_lookup: Option<turmeric_api::replay::KekLookup>,
) -> Option<(AppState, String)> {
    let control = control().await?;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let org = control.create_org(&suffix, "API test", &Actor::Platform).await.unwrap();
    control.create_project(NewProject {
        org_id: org.id,
        slug: "test".into(),
        name: "Test".into(),
        ch_project_id: format!("ch-{suffix}"),
        origins: vec!["https://test.example".into()],
        settings: ProjectSettings::default(),
    }, &Actor::Platform).await.unwrap();
    let token = control.create_api_token(NewApiToken {
        org: org.id,
        actor: Actor::Platform,
        scopes: Scope::ALL.to_vec(),
        project: None,
        min_role: Role::Owner,
        expires_at: None,
    }, &Actor::Platform).await.unwrap();
    Some((AppState {
        control,
        sdk: None,
        clickhouse,
        metrics: turmeric_telemetry::Metrics::in_memory(),
        objects,
        kek_lookup,
    }, token.plaintext))
}

pub async fn project_state(
    ch_project_id: &str,
    clickhouse: clickhouse::Client,
    objects: Option<turmeric_objects::Storage>,
    kek_lookup: Option<turmeric_api::replay::KekLookup>,
) -> Option<(AppState, String, uuid::Uuid)> {
    let control = control().await?;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let org = control.create_org(&suffix, "API test", &Actor::Platform).await.unwrap();
    let project = control.create_project(NewProject {
        org_id: org.id, slug: "test".into(), name: "Test".into(), ch_project_id: ch_project_id.into(),
        origins: vec!["https://test.example".into()], settings: ProjectSettings::default(),
    }, &Actor::Platform).await.unwrap();
    let token = control.create_api_token(NewApiToken {
        org: org.id, actor: Actor::Platform, scopes: Scope::ALL.to_vec(), project: None,
        min_role: Role::Owner, expires_at: None,
    }, &Actor::Platform).await.unwrap();
    Some((AppState { control, sdk: None, clickhouse, metrics: turmeric_telemetry::Metrics::in_memory(), objects, kek_lookup }, token.plaintext, project.project.id))
}
