#![allow(dead_code)] // Each test binary includes this module and uses a subset.
use turmeric_api::AppState;

use turmeric_control::{Actor, Control, NewApiToken, NewProject, ProjectSettings, Role, Scope};

use std::collections::BTreeMap;

/// Provisioning rewrites the shared profile and quota, so tests that need
/// readers take this lock instead of racing `clickhouse-sync` semantics.
pub(crate) static PROVISION: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A factory holding reader credentials for `ch_project_ids`, provisioned
/// through the real ClickHouse path. `None` without a ClickHouse URL.
pub async fn readers(ch_project_ids: &[&str]) -> Option<turmeric_chaccess::ReaderFactory> {
    let url = std::env::var("TURMERIC_CLICKHOUSE_URL").ok()?;
    let admin = turmeric_store::client(&url, "default", "");
    let _guard = PROVISION.lock().await;
    let mut projects = BTreeMap::new();
    for ch_project_id in ch_project_ids {
        let project = turmeric_control::Project {
            id: uuid::Uuid::new_v4(),
            org_id: uuid::Uuid::new_v4(),
            slug: (*ch_project_id).to_owned(),
            name: (*ch_project_id).to_owned(),
            ch_project_id: (*ch_project_id).to_owned(),
            version: 1,
            managed_by: None,
            created_at: chrono::Utc::now(),
        };
        let credentials = turmeric_chaccess::ensure_project(&admin, &project)
            .await
            .expect("project reader");
        projects.insert(
            (*ch_project_id).to_owned(),
            serde_json::json!({ "password": credentials.password }),
        );
    }
    let document =
        serde_json::json!({ "version": 2, "projects": projects, "restricted": {} }).to_string();
    let manifest =
        turmeric_chaccess::ReaderManifest::parse(document.as_bytes()).expect("reader manifest");
    Some(turmeric_chaccess::ReaderFactory::new(url, manifest))
}

pub async fn control() -> Option<Control> {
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
    Some(control)
}

pub async fn project_state(
    ch_project_id: &str,
    clickhouse: clickhouse::Client,
    objects: Option<turmeric_objects::Storage>,
    kek_lookup: Option<turmeric_protocol::replay::KekLookup>,
) -> Option<(AppState, String, uuid::Uuid)> {
    let control = control().await?;
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let org = control
        .create_org(&format!("api-{suffix}"), "API test", &Actor::Platform)
        .await
        .unwrap();
    let project = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: "test".into(),
                name: "Test".into(),
                ch_project_id: ch_project_id.into(),
                origins: vec!["https://test.example".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let token = control
        .create_api_token(
            NewApiToken {
                org: org.id,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: Some(project.project.id),
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    Some((
        AppState {
            control,
            sdk: None,
            clickhouse,
            readers: None,
            metrics: turmeric_telemetry::Metrics::in_memory(),
            objects,
            kek_lookup,
            nats: None,
            erasure_start: 0,
            erasure_end: 24 * 60,
            jwt_verifier: None,
            agent_runtime: None,
            query_cache: turmeric_api::query_cache::Cache::new(),
        },
        token.plaintext,
        project.project.id,
    ))
}
