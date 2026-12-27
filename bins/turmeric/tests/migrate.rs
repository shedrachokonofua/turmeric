//! How the shipped `turmeric migrate` command waits for Postgres.
//!
//! The service cases skip unless their URLs are set.
//! `TURMERIC_REQUIRE_SERVICES=1` turns a missing URL into a failure.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::process::{Command, Output};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use sqlx::Connection as _;
use uuid::Uuid;

const CONNECTING: &str = "connecting to the required Postgres control-plane database";

fn service(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("{name} must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: {name} not set");
            None
        }
    }
}

/// Runs `migrate` as production does: no `acquire_timeout_secs`.
fn migrate(database_url: &str, clickhouse_url: &str) -> Output {
    let path = std::env::temp_dir().join(format!("turmeric-migrate-{}.toml", Uuid::new_v4()));
    std::fs::write(
        &path,
        format!(
            "[control]\ndatabase_url = {database_url:?}\n\n[clickhouse]\nurl = {clickhouse_url:?}\nuser = \"default\"\n"
        ),
    )
    .unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_turmeric"))
        .arg("--config")
        .arg(&path)
        .arg("migrate")
        .env_remove("TURMERIC_DATABASE_URL")
        .env_remove("TURMERIC_CLICKHOUSE_URL")
        .env_remove("TURMERIC_CLICKHOUSE_USER")
        .env_remove("TURMERIC_CLICKHOUSE_PASSWORD")
        .output()
        .unwrap();
    std::fs::remove_file(path).unwrap();
    output
}

async fn fresh_database(server: &str) -> url::Url {
    let name = format!("tmig_{}", Uuid::new_v4().simple());
    let mut admin = sqlx::PgConnection::connect(server).await.expect("postgres");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin)
        .await
        .expect("create database");
    let mut url = url::Url::parse(server).expect("database url");
    url.set_path(&name);
    // The default `sslmode` sends the SSLRequest the faults answer.
    url.set_query(None);
    url
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    Reset,
    BadSslReply,
}

/// A listener that breaks its first connection and forwards every later one to
/// `database`. Returns the URL that goes through it.
fn break_first_connection(database: &url::Url, fault: Fault) -> url::Url {
    let upstream = (
        database.host_str().expect("database host").to_owned(),
        database.port().unwrap_or(5432),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut url = database.clone();
    url.set_host(Some("127.0.0.1")).unwrap();
    url.set_port(Some(listener.local_addr().unwrap().port()))
        .unwrap();
    std::thread::spawn(move || {
        let (mut first, _) = listener.accept().unwrap();
        match fault {
            // Closing with the request still unread sends a TCP reset.
            Fault::Reset => {
                first.peek(&mut [0]).unwrap();
                drop(first);
            }
            Fault::BadSslReply => {
                first.read_exact(&mut [0; 8]).unwrap();
                first.write_all(b"X").unwrap();
                std::thread::spawn(move || std::io::copy(&mut first, &mut std::io::sink()));
            }
        }
        for client in listener.incoming() {
            let client = client.unwrap();
            let server = TcpStream::connect((upstream.0.as_str(), upstream.1)).unwrap();
            forward(client.try_clone().unwrap(), server.try_clone().unwrap());
            forward(server, client);
        }
    });
    url
}

fn forward(mut from: TcpStream, mut to: TcpStream) {
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut from, &mut to);
        let _ = to.shutdown(Shutdown::Write);
    });
}

#[tokio::test]
async fn migrate_retries_a_reset_and_a_bad_ssl_reply() {
    let (Some(pg), Some(ch)) = (
        service("TURMERIC_DATABASE_URL"),
        service("TURMERIC_CLICKHOUSE_URL"),
    ) else {
        return;
    };
    // One after the other: both apply the schema of the same ClickHouse.
    for fault in [Fault::Reset, Fault::BadSslReply] {
        let database = fresh_database(&pg).await;
        let output = migrate(break_first_connection(&database, fault).as_str(), &ch);
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success(), "{fault:?}: {error}");
        assert!(error.contains("retrying"), "{fault:?}: {error}");
    }
}

/// Takes 60 seconds: the first attempt runs into sqlx's 30 second acquire
/// timeout, and the deadline cuts the second one short.
#[test]
fn migrate_stops_after_60_seconds_while_postgres_hangs() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!(
        "postgres://turmeric@{}/turmeric",
        listener.local_addr().unwrap()
    );
    let (accepted, attempts) = mpsc::channel();
    std::thread::spawn(move || {
        // Held open and never answered.
        for stream in listener.incoming() {
            accepted.send(stream.unwrap()).unwrap();
        }
    });
    let started = Instant::now();
    let output = migrate(&url, "http://127.0.0.1:1");
    let elapsed = started.elapsed();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{error}");
    assert!(error.contains(&format!("Error: {CONNECTING}")), "{error}");
    assert!(
        elapsed >= Duration::from_secs(59) && elapsed < Duration::from_secs(70),
        "{elapsed:?}: {error}"
    );
    assert_eq!(attempts.try_iter().count(), 2, "{error}");
}

#[tokio::test]
async fn migrate_does_not_retry_a_failed_schema_change() {
    let Some(pg) = service("TURMERIC_DATABASE_URL") else {
        return;
    };
    let database = fresh_database(&pg).await;
    let mut db = sqlx::PgConnection::connect(database.as_str())
        .await
        .expect("fresh database");
    // A sequence keeps its value when the failed statement rolls back, so it
    // counts the attempts.
    sqlx::raw_sql(
        "CREATE SEQUENCE schema_attempts;
         CREATE FUNCTION refuse_schema() RETURNS event_trigger LANGUAGE plpgsql AS
           $$ BEGIN PERFORM nextval('schema_attempts'); RAISE 'schema change refused'; END $$;
         CREATE EVENT TRIGGER refuse_schema ON ddl_command_start EXECUTE FUNCTION refuse_schema();",
    )
    .execute(&mut db)
    .await
    .expect("event trigger");

    let output = migrate(database.as_str(), "http://127.0.0.1:1");

    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{error}");
    assert!(error.contains("schema change refused"), "{error}");
    let attempts: i64 = sqlx::query_scalar("SELECT last_value FROM schema_attempts")
        .fetch_one(&mut db)
        .await
        .unwrap();
    assert_eq!(attempts, 1, "{error}");
}
