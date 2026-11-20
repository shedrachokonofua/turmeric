//! Exercise the shipped CLI against required control settings and real Postgres.
use std::process::{Command, Output};

use turmeric_control::{Actor, Control, NewProject, ProjectSettings};
use uuid::Uuid;

struct Config(std::path::PathBuf);

impl Config {
    fn new(text: &str) -> Self {
        let path = std::env::temp_dir().join(format!("turmeric-{}.toml", Uuid::new_v4()));
        std::fs::write(&path, text).unwrap();
        Self(path)
    }

    fn run(&self, args: &[&str]) -> Output {
        self.run_with_env(args, &[])
    }

    fn run_with_env(&self, args: &[&str], envs: &[(&str, &str)]) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_turmeric"));
        command
            .arg("--config")
            .arg(&self.0)
            .args(args)
            .env_remove("TURMERIC_DATABASE_URL")
            .env_remove("TURMERIC_NATS_URL");
        for (name, value) in envs {
            command.env(name, value);
        }
        command.output().unwrap()
    }
}

impl Drop for Config {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[test]
fn runtime_roles_reject_missing_control_before_serving() {
    let config = Config::new("");
    for role in ["api", "ingest", "worker", "migrate"] {
        let output = config.run(&[role]);
        assert!(!output.status.success(), "{role}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("[control] is required"), "{role}: {error}");
    }
}

#[test]
fn runtime_roles_reject_unreachable_postgres_before_serving() {
    let config = Config::new(
        "[control]\ndatabase_url = 'postgres://turmeric@127.0.0.1:1/turmeric?connect_timeout=1'",
    );
    for role in ["api", "ingest", "worker", "migrate"] {
        let output = config.run(&[role]);
        assert!(!output.status.success(), "{role}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(
            error.contains("connecting to the required Postgres control-plane database"),
            "{role}: {error}"
        );
    }
}

#[test]
fn runtime_roles_reject_malformed_nats_url_without_exposing_it() {
    let config = Config::new(
        "[control]\ndatabase_url = 'postgres://turmeric@127.0.0.1:1/turmeric?connect_timeout=1'",
    );
    for role in ["api", "ingest", "worker", "migrate"] {
        let output = config.run_with_env(
            &[role],
            &[(
                "TURMERIC_NATS_URL",
                "nats://sentinel-user:sentinel-password@",
            )],
        );
        assert!(!output.status.success(), "{role}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!error.contains("sentinel"), "{role}: {error}");
        assert!(error.contains("nats.url"), "{role}: {error}");
    }
}

#[test]
fn runtime_roles_redact_nats_credentials_when_the_endpoint_is_unreachable() {
    let database_url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert_ne!(
                std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
                Ok("1")
            );
            eprintln!("skipping: TURMERIC_DATABASE_URL not set");
            return;
        }
    };
    let config = Config::new(&format!("[control]\ndatabase_url = {database_url:?}"));
    for role in ["api", "ingest", "worker"] {
        let output = config.run_with_env(
            &[role],
            &[(
                "TURMERIC_NATS_URL",
                "nats://sentinel-user:sentinel-password@127.0.0.1:1",
            )],
        );
        assert!(!output.status.success(), "{role}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!error.contains("sentinel"), "{role}: {error}");
        assert!(
            error.contains("connecting to NATS at nats://127.0.0.1:1"),
            "{role}: {error}"
        );
    }
}

#[tokio::test]
async fn cli_mints_uuid_and_slug_with_database_identity_origins_and_keys() {
    let url = match std::env::var("TURMERIC_DATABASE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert_ne!(
                std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
                Ok("1")
            );
            eprintln!("skipping: TURMERIC_DATABASE_URL not set");
            return;
        }
    };
    let control = Control::connect(&url).await.unwrap();
    control.migrate().await.unwrap();
    let slug = format!("mint-{}", Uuid::new_v4().simple());
    let org = control
        .create_org(&slug, "CLI test", &Actor::Platform)
        .await
        .unwrap();
    let created = control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: slug.clone(),
                name: "CLI test".into(),
                ch_project_id: format!("ch-{}", Uuid::new_v4().simple()),
                origins: vec!["https://app.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .unwrap();
    let config = Config::new(&format!("[control]\ndatabase_url = {url:?}"));
    for selector in [created.project.id.to_string(), slug] {
        let args = [
            "token",
            "mint",
            "--project",
            &selector,
            "--origin",
            "https://app.test",
            "--session-id",
            "session",
            "--ttl-secs",
            "60",
        ];
        let output = config.run(&args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let token = String::from_utf8(output.stdout).unwrap();
        let claims = turmeric_token::verify(
            token.trim(),
            &|kid| (kid == created.signing_key.kid).then(|| created.signing_key.key_bytes.clone()),
            chrono::Utc::now().timestamp(),
            Some("https://app.test"),
        )
        .unwrap();
        assert_eq!(claims.project, created.project.ch_project_id);
        assert_eq!(claims.session_id, "session");
        assert_eq!(claims.exp - claims.iat, 60);
        let rejected = config.run(&[
            "token",
            "mint",
            "--project",
            &selector,
            "--origin",
            "https://evil.test",
            "--session-id",
            "session",
        ]);
        assert!(!rejected.status.success());
        assert!(
            String::from_utf8_lossy(&rejected.stderr)
                .contains("origin is not in project.allowed_origins")
        );
    }
}
