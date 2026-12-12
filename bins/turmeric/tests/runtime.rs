//! Exercise the shipped CLI against required control settings and real Postgres.
use std::io::{BufRead, BufReader};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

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
            .env_remove("TURMERIC_NATS_URL")
            .env_remove("TURMERIC_NATS_CA_FILE")
            .env_remove("TURMERIC_NATS_CLIENT_CERT_FILE")
            .env_remove("TURMERIC_NATS_CLIENT_KEY_FILE");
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

/// A private NATS server with one user, so URL credential handling is tested
/// against a server that actually rejects anonymous clients.
struct NatsServer {
    child: Child,
    dir: std::path::PathBuf,
    port: u16,
    user: String,
    password: String,
}

impl NatsServer {
    fn start(user: &str, password: &str) -> Option<Self> {
        let port = TcpListener::bind("127.0.0.1:0")
            .ok()?
            .local_addr()
            .ok()?
            .port();
        let dir = std::env::temp_dir().join(format!("turmeric-nats-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).ok()?;
        let port_arg = port.to_string();
        let child = Command::new("nats-server")
            .args(["-js", "-sd"])
            .arg(&dir)
            .args(["-a", "127.0.0.1", "-p", port_arg.as_str()])
            .args(["--user", user, "--pass", password])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;
        let server = Self {
            child,
            dir,
            port,
            user: user.to_owned(),
            password: password.to_owned(),
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return Some(server);
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        None
    }

    fn url(&self) -> String {
        self.url_with_password(&self.password)
    }

    fn url_with_password(&self, password: &str) -> String {
        format!("nats://{}:{}@127.0.0.1:{}", self.user, password, self.port)
    }
}

impl Drop for NatsServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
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
        "[control]\ndatabase_url = 'postgres://turmeric@127.0.0.1:1/turmeric?connect_timeout=1'\nacquire_timeout_secs = 2",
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
        "[control]\ndatabase_url = 'postgres://turmeric@127.0.0.1:1/turmeric?connect_timeout=1'\nacquire_timeout_secs = 2",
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
fn runtime_roles_reject_toml_type_errors_without_exposing_credentials() {
    let config = Config::new(
        "nats = 'nats://sentinel-user:sentinel-password@nats.example.test:4222'\n[control]\ndatabase_url = 'postgres://turmeric@127.0.0.1:1/turmeric?connect_timeout=1'\nacquire_timeout_secs = 2",
    );
    for role in ["api", "ingest", "worker", "migrate"] {
        let output = config.run(&[role]);
        assert!(!output.status.success(), "{role}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!error.contains("sentinel"), "{role}: {error}");
        assert!(error.contains("invalid type"), "{role}: {error}");
    }
}

#[test]
fn runtime_roles_reject_toml_unknown_fields_without_exposing_credentials() {
    let config = Config::new(
        "\"nats://sentinel-user:sentinel-password@nats.example.test:4222\" = 1\n[control]\ndatabase_url = 'postgres://turmeric@127.0.0.1:1/turmeric?connect_timeout=1'\nacquire_timeout_secs = 2",
    );
    for role in ["api", "ingest", "worker", "migrate"] {
        let output = config.run(&[role]);
        assert!(!output.status.success(), "{role}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(!error.contains("sentinel"), "{role}: {error}");
        assert!(error.contains("unknown field"), "{role}: {error}");
    }
}

#[test]
fn runtime_roles_reject_embedded_backtick_fields_without_exposing_credentials() {
    let config = Config::new(
        "\"nats://sentinel-user:before`sentinel-password@nats.example.test:4222\" = 1\n[control]\ndatabase_url = 'postgres://turmeric@127.0.0.1:1/turmeric?connect_timeout=1'\nacquire_timeout_secs = 2",
    );
    for role in ["api", "ingest", "worker", "migrate"] {
        let output = config.run(&[role]);
        assert!(!output.status.success(), "{role}");
        let error = String::from_utf8_lossy(&output.stderr);
        for secret in ["sentinel", "before", "nats.example.test", "4222"] {
            assert!(!error.contains(secret), "{role}: {error}");
        }
        assert!(error.contains("unknown field"), "{role}: {error}");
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

#[test]
fn nats_url_userinfo_authenticates_the_worker() {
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
    let Some(server) = NatsServer::start("ingest", "sentinel-password") else {
        assert_ne!(
            std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
            Ok("1")
        );
        eprintln!("skipping: nats-server is not available");
        return;
    };
    let config = Config::new(&format!("[control]\ndatabase_url = {database_url:?}"));
    let mut child = Command::new(env!("CARGO_BIN_EXE_turmeric"))
        .arg("--config")
        .arg(&config.0)
        .arg("worker")
        .env(
            "RUST_LOG",
            "info,async_nats::connection[{connect_info}]=trace",
        )
        .env("TURMERIC_NATS_URL", server.url())
        .env_remove("TURMERIC_DATABASE_URL")
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let (tx, rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            if tx.send(line).is_err() {
                break;
            }
        }
    });
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut output = String::new();
    let mut connected = false;
    while Instant::now() < deadline {
        match rx.recv_timeout(Duration::from_millis(250)) {
            Ok(line) => {
                connected |= line.contains("connected successfully");
                output.push_str(&line);
                output.push('\n');
                if connected {
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Ok(Some(status)) = child.try_wait() {
                    output.push_str(&format!("worker exited with {status}\n"));
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    let _ = reader.join();
    assert!(connected, "worker did not authenticate: {output}");
    assert!(!output.contains("authorization violation"), "{output}");
    assert!(!output.contains("sentinel"), "{output}");
}

#[test]
fn nats_auth_rejection_does_not_trace_credentials() {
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
    let Some(server) = NatsServer::start("ingest", "sentinel-password") else {
        assert_ne!(
            std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
            Ok("1")
        );
        eprintln!("skipping: nats-server is not available");
        return;
    };
    let config = Config::new(&format!("[control]\ndatabase_url = {database_url:?}"));
    let output = Command::new(env!("CARGO_BIN_EXE_turmeric"))
        .arg("--config")
        .arg(&config.0)
        .arg("worker")
        .env(
            "RUST_LOG",
            "info,async_nats::connection[{connect_info}]=trace",
        )
        .env(
            "TURMERIC_NATS_URL",
            server.url_with_password("sentinel-wrong-password"),
        )
        .env_remove("TURMERIC_DATABASE_URL")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!error.contains("sentinel"), "{error}");
    assert!(error.contains("authorization violation"), "{error}");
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
