use std::sync::Arc;
use turmeric_control::{Actor, Control, NewProject, ProjectCache, ProjectSettings};

pub async fn projects(origin: &str, key: &[u8]) -> Option<(Arc<ProjectCache>, String)> {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert_ne!(
                std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
                Ok("1")
            );
            return None;
        }
    };
    let control = Control::connect(&url).await.unwrap();
    control.migrate().await.unwrap();
    let actor = Actor::Platform;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("ingest-{suffix}"), "Ingest test", &actor)
        .await
        .unwrap();
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "test".into(),
                name: "Test".into(),
                ch_project_id: format!("it-{suffix}"),
                origins: vec![origin.into()],
                settings: ProjectSettings::default(),
            },
            &actor,
        )
        .await
        .unwrap();
    control
        .add_signing_key(created.project.id, "k1", key.to_vec(), &actor)
        .await
        .unwrap();
    Some((
        Arc::new(ProjectCache::new(control)),
        created.project.ch_project_id,
    ))
}
