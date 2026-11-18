//! Concurrent ClickHouse migrations on an empty database.
//!
//! The migrator hardcodes database `turmeric`, so a private `clickhouse-server`
//! on its own ports and data directory provides the empty database. The shared
//! CI instance is never dropped. Both calls must return `Ok` and record each
//! shipped migration exactly once.

use std::fs;
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde::Deserialize;

#[path = "support.rs"]
mod support;

#[derive(clickhouse::Row, Deserialize)]
struct Count {
    rows: u64,
}

struct PrivateClickHouse {
    child: Child,
    directory: PathBuf,
    http_port: u16,
}

impl PrivateClickHouse {
    async fn start() -> Option<Self> {
        let directory = std::env::temp_dir().join(format!(
            "turmeric-clickhouse-{}",
            uuid::Uuid::new_v4().simple()
        ));
        fs::create_dir_all(directory.join("data")).expect("creates the private data directory");
        let log = fs::File::create(directory.join("clickhouse.log")).expect("creates the log");
        let (tcp_port, http_port, interserver_port, mysql_port, postgresql_port) = free_ports();
        let child = match Command::new("clickhouse")
            .arg("server")
            .arg("--")
            .arg(format!("--path={}", directory.join("data").display()))
            .arg(format!("--tcp_port={tcp_port}"))
            .arg(format!("--http_port={http_port}"))
            .arg(format!("--interserver_http_port={interserver_port}"))
            .arg(format!("--mysql_port={mysql_port}"))
            .arg(format!("--postgresql_port={postgresql_port}"))
            .arg("--listen_host=127.0.0.1")
            .current_dir(&directory)
            .stdout(Stdio::from(log.try_clone().expect("clones the log")))
            .stderr(Stdio::from(log))
            .spawn()
        {
            Ok(child) => child,
            Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
                panic!("clickhouse must be on PATH when TURMERIC_REQUIRE_SERVICES=1")
            }
            Err(_) => {
                eprintln!("skipping: clickhouse is not on PATH");
                let _ = fs::remove_dir_all(&directory);
                return None;
            }
        };
        let mut server = Self {
            child,
            directory,
            http_port,
        };
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            if ready(http_port) {
                return Some(server);
            }
            if let Some(status) = server.child.try_wait().expect("checks clickhouse") {
                panic!(
                    "private clickhouse exited with {status}; log: {}",
                    fs::read_to_string(server.directory.join("clickhouse.log")).unwrap_or_default()
                );
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "private clickhouse did not become ready; log: {}",
            fs::read_to_string(server.directory.join("clickhouse.log")).unwrap_or_default()
        );
    }
}

impl Drop for PrivateClickHouse {
    fn drop(&mut self) {
        // `clickhouse server` runs a watchdog parent and the server child. The
        // server writes its own pid to `data/status`; terminate both.
        if let Ok(status) = fs::read_to_string(self.directory.join("data/status"))
            && let Some(pid) = status
                .lines()
                .find_map(|line| line.strip_prefix("PID: "))
                .map(str::to_owned)
        {
            let _ = Command::new("kill").arg(pid).status();
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.directory);
    }
}

fn free_ports() -> (u16, u16, u16, u16, u16) {
    let mut ports = Vec::new();
    while ports.len() < 5 {
        let port = TcpListener::bind("127.0.0.1:0")
            .expect("binds an ephemeral port")
            .local_addr()
            .expect("reads the ephemeral address")
            .port();
        if !ports.contains(&port) {
            ports.push(port);
        }
    }
    (ports[0], ports[1], ports[2], ports[3], ports[4])
}

fn ready(port: u16) -> bool {
    let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
    let _ = stream.write_all(b"GET /ping HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
    let mut response = String::new();
    stream.read_to_string(&mut response).is_ok() && response.contains("200 OK")
}

fn shipped_migrations() -> u64 {
    fs::read_dir(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../schema")
            .as_path(),
    )
    .expect("reads the schema directory")
    .filter_map(Result::ok)
    .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "sql"))
    .count() as u64
}

#[tokio::test]
async fn concurrent_migrations_serialize_on_an_empty_database() {
    let Some(control) = support::migration_control().await else {
        return;
    };
    let Some(server) = PrivateClickHouse::start().await else {
        return;
    };
    let client = turmeric_store::client(
        &format!("http://127.0.0.1:{}", server.http_port),
        "default",
        "",
    );
    let (first, second) = tokio::join!(
        turmeric_store::migrate(&client, &control),
        turmeric_store::migrate(&client, &control),
    );
    first.expect("first migrator");
    second.expect("second migrator");
    let applied: Count = client
        .query("SELECT count() AS rows FROM turmeric.schema_migrations FINAL")
        .fetch_one()
        .await
        .expect("counts applied migrations");
    let shipped = shipped_migrations();
    assert!(shipped > 0, "the schema directory contains migrations");
    assert_eq!(applied.rows, shipped);
}

#[derive(clickhouse::Row, Deserialize)]
struct Version {
    version: u32,
}

/// A database that already recorded version 12, the last migration on main
/// before `013_replay_distinct.sql`, must apply 13 without a checksum error.
/// The shared CI database is in that state on an upgrade; this reproduces it
/// on a private instance by dropping only the version-13 record after a full
/// migrate and running the migrator again.
#[tokio::test]
async fn an_upgrade_from_recorded_12_applies_13() {
    let Some(control) = support::migration_control().await else {
        return;
    };
    let Some(server) = PrivateClickHouse::start().await else {
        return;
    };
    let client = turmeric_store::client(
        &format!("http://127.0.0.1:{}", server.http_port),
        "default",
        "",
    );
    turmeric_store::migrate(&client, &control)
        .await
        .expect("fresh migrate applies 012 then 013");
    let fresh: Vec<Version> = client
        .query("SELECT version FROM turmeric.schema_migrations FINAL WHERE version IN (12, 13) ORDER BY version")
        .fetch_all()
        .await
        .expect("reads the fresh versions");
    assert_eq!(
        fresh.iter().map(|row| row.version).collect::<Vec<_>>(),
        vec![12, 13]
    );
    // Keep 12 and its checksum, forget 13: the state of a database upgraded
    // from main. Reapplying 13 succeeds and records it once.
    client
        .query("ALTER TABLE turmeric.schema_migrations DELETE WHERE version = 13 SETTINGS mutations_sync = 2")
        .execute()
        .await
        .expect("drops the version-13 record");
    let recorded: Count = client
        .query("SELECT count() AS rows FROM turmeric.schema_migrations FINAL WHERE version = 13")
        .fetch_one()
        .await
        .expect("counts version 13");
    assert_eq!(recorded.rows, 0);
    turmeric_store::migrate(&client, &control)
        .await
        .expect("upgrade with 12 recorded applies 013");
    let applied: Vec<Version> = client
        .query("SELECT version FROM turmeric.schema_migrations FINAL WHERE version = 13")
        .fetch_all()
        .await
        .expect("reads version 13");
    assert_eq!(applied.len(), 1);
}

