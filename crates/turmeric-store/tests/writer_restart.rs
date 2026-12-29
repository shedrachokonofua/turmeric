//! The writer survives a NATS restart and drains what queued while it was
//! away. A private `nats-server` is started, killed and restarted on its own
//! port and store directory: the shared server in `.gitlab-ci.yml` backs every
//! concurrent test, and restarting it would fail them.
//!
//! Without `TURMERIC_CLICKHOUSE_URL` and `TURMERIC_DATABASE_URL` this prints a
//! skip notice and returns; with `TURMERIC_REQUIRE_SERVICES=1` it panics
//! instead, so CI cannot pass by skipping.

use std::net::TcpListener;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use futures_util::StreamExt as _;

use chrono::{DateTime, Utc};
use clickhouse::Client;
use serde_json::json;
use turmeric_control::{Actor, Control, NewProject, ProjectSettings, RetentionCache};
use turmeric_ingest::stream::{self, StreamSettings};
use turmeric_protocol::{
    SubjectKind, ingest_subject,
    ingested::{IngestedBatch, IngestedEvent},
};
use turmeric_store::writer::{self, WriterSettings};
use uuid::Uuid;

const RETENTION_DAYS: u32 = 365;

fn required(name: &str) -> Option<String> {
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

fn free_port() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("binds an ephemeral port");
    listener.local_addr().expect("local address").port()
}

struct NatsServer {
    child: Child,
    port: u16,
    monitor: u16,
}

impl NatsServer {
    fn start(directory: &std::path::Path) -> Option<Self> {
        Self::start_on(directory, free_port(), free_port())
    }

    /// Restarts on the same client and monitoring ports: the writer's NATS
    /// client only reconnects to the address it was given.
    fn restart(&self, directory: &std::path::Path) -> Self {
        Self::start_on(directory, self.port, self.monitor)
            .expect("nats-server restarts after its first start")
    }

    fn start_on(directory: &std::path::Path, port: u16, monitor: u16) -> Option<Self> {
        std::fs::create_dir_all(directory).expect("creates the NATS store directory");
        let child = match Command::new("nats-server")
            .args([
                "-js",
                "-sd",
                directory.to_str().expect("utf-8 store directory"),
                "-a",
                "127.0.0.1",
                "-p",
                &port.to_string(),
                "-m",
                &monitor.to_string(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        {
            Ok(child) => child,
            Err(err) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
                panic!("nats-server must be installed when TURMERIC_REQUIRE_SERVICES=1: {err}")
            }
            Err(err) => {
                eprintln!("skipping: nats-server not available: {err}");
                return None;
            }
        };
        let server = Self {
            child,
            port,
            monitor,
        };
        server.wait_ready();
        Some(server)
    }

    /// Polls the monitoring endpoint until JetStream accepts requests, so the
    /// worker's first `get_stream` cannot race the server's own startup.
    fn wait_ready(&self) {
        for _ in 0..240 {
            if self.probes_jetstream() {
                return;
            }
            std::thread::sleep(Duration::from_millis(125));
        }
        panic!("nats-server did not become ready on port {}", self.port);
    }

    fn probes_jetstream(&self) -> bool {
        use std::io::{Read as _, Write as _};
        let Ok(mut stream) = std::net::TcpStream::connect(("127.0.0.1", self.monitor)) else {
            return false;
        };
        let _ = stream.write_all(
            b"GET /healthz?js-enabled-only=true HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        );
        let mut body = String::new();
        let _ = stream.read_to_string(&mut body);
        body.starts_with("HTTP/1.1 200")
    }

    fn url(&self) -> String {
        format!("nats://127.0.0.1:{}", self.port)
    }

    /// Sends SIGKILL: the writer must treat a server that vanishes without
    /// warning like any other transport failure.
    fn kill(&mut self) {
        self.child.kill().expect("kills nats-server");
        self.child.wait().expect("reaps nats-server");
    }
}

impl Drop for NatsServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn batch(project: &str, batch_id: &str) -> IngestedBatch {
    let ts: DateTime<Utc> = "2026-10-20T12:00:00.000Z".parse().expect("timestamp");
    IngestedBatch {
        batch_id: batch_id.into(),
        project_id: project.into(),
        received_at: ts,
        sent_at: ts,
        skew_ms: 0,
        attempt: 1,
        token_session_id: "session-1".into(),
        token_user: None,
        events: vec![IngestedEvent {
            uuid: Uuid::new_v4(),
            event: "$pageview".into(),
            distinct_id: "anon-1".into(),
            session_id: format!("sdk-{project}"),
            client_ts: ts,
            ts,
            properties: json!({"$current_url": "https://app.test/restart"})
                .as_object()
                .expect("object")
                .clone(),
            groups: Default::default(),
            release: "1.0.0".into(),
            trace_id: String::new(),
            span_id: String::new(),
        }],
    }
}

fn test_symbolicator() -> std::sync::Arc<tokio::sync::Mutex<turmeric_symbolicate::Symbolicator>> {
    std::sync::Arc::new(tokio::sync::Mutex::new(
        turmeric_symbolicate::Symbolicator::new(
            turmeric_symbolicate::DEFAULT_CACHE_BYTES,
            turmeric_telemetry::Metrics::in_memory(),
        ),
    ))
}

async fn stored_events(client: &Client, project: &str) -> u64 {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct Count {
        count: u64,
    }
    client
        .query("SELECT count() AS count FROM turmeric.events WHERE project_id = ?")
        .bind(project)
        .fetch_one::<Count>()
        .await
        .expect("counts stored events")
        .count
}

#[tokio::test]
async fn the_writer_survives_a_nats_restart_and_drains_the_backlog() {
    let Some(clickhouse_url) = required("TURMERIC_CLICKHOUSE_URL") else {
        return;
    };
    let Some(database_url) = required("TURMERIC_DATABASE_URL") else {
        return;
    };
    let directory = std::env::temp_dir().join(format!("turmeric-nats-{}", Uuid::new_v4().simple()));
    let Some(mut server) = NatsServer::start(&directory) else {
        return;
    };

    let control = Control::connect(&database_url)
        .await
        .expect("connects control");
    control.migrate().await.expect("migrates control");
    let client = turmeric_store::client(&clickhouse_url, "default", "");
    turmeric_store::migrate(&client, &control)
        .await
        .expect("migrates");
    let project = format!("restart-{}", Uuid::new_v4().simple());
    let org = control
        .create_org(
            &format!("org-{}", Uuid::new_v4().simple()),
            "test",
            &Actor::Platform,
        )
        .await
        .expect("creates org");
    control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: project.clone(),
                name: "test".into(),
                ch_project_id: project.clone(),
                origins: vec!["https://app.test".into()],
                settings: ProjectSettings {
                    retention_days: RETENTION_DAYS,
                    ..Default::default()
                },
            },
            &Actor::Platform,
        )
        .await
        .expect("creates project");
    let projects = std::sync::Arc::new(RetentionCache::new(control));

    let nats = async_nats::connect(server.url())
        .await
        .expect("connects to the private NATS");
    let js = async_nats::jetstream::new(nats);
    stream::ensure_stream(
        &js,
        &StreamSettings {
            replicas: 1,
            duplicate_window: Duration::from_secs(86_400),
            max_age: Duration::from_secs(259_200),
            max_bytes: 3_221_225_472,
        },
    )
    .await
    .expect("creates the ingest stream");

    let consumer_name = format!("ch-writer-restart-{}", Uuid::new_v4().simple());
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(writer::run(
        js.clone(),
        client.clone(),
        WriterSettings {
            consumer_name: consumer_name.clone(),
            project: None,
            projects,
            metrics: turmeric_telemetry::Metrics::in_memory(),
            object_storage: None,
            symbolicator: test_symbolicator(),
        },
        async move {
            let _ = stopped.changed().await;
        },
    ));

    let subject = ingest_subject(&project, SubjectKind::Events);
    js.publish(
        subject.clone(),
        serde_json::to_vec(&batch(&project, "before-restart"))
            .expect("encodes")
            .into(),
    )
    .await
    .expect("publishes")
    .await
    .expect("acked");

    // The events consumer keeps the bare name while it exists, and carries
    // the generation in its name once that one is gone. A batch that fails
    // every delivery is bounded here, not by a server default.
    let stream_handle = js
        .get_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("the ingest stream exists");
    let consumer = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let mut names = stream_handle.consumer_names();
            while let Some(name) = names.next().await {
                let Ok(name) = name else { continue };
                if name != consumer_name && !name.starts_with(&format!("{consumer_name}-")) {
                    continue;
                }
                if let Ok(consumer) = stream_handle
                    .get_consumer::<async_nats::jetstream::consumer::pull::Config>(&name)
                    .await
                {
                    return consumer;
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the writer creates its consumer");
    let config = &consumer.cached_info().config;
    assert_eq!(config.max_deliver, writer::MAX_DELIVER);
    assert_eq!(config.max_ack_pending, writer::MAX_ACK_PENDING);
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if stored_events(&client, &project).await >= 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the first batch is stored");

    let port = server.port;
    server.kill();
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        !worker.is_finished(),
        "a killed NATS server must not stop the writer"
    );
    server = server.restart(&directory);
    assert_eq!(
        server.port, port,
        "the restart must listen where the writer's client reconnects"
    );

    js.publish(
        subject,
        serde_json::to_vec(&batch(&project, "after-restart"))
            .expect("encodes")
            .into(),
    )
    .await
    .expect("publishes after the restart")
    .await
    .expect("acked");
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if stored_events(&client, &project).await >= 2 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the backlog after the restart is drained");
    assert!(
        !worker.is_finished(),
        "the writer keeps running once the backlog is stored"
    );

    let _ = stop.send(true);
    tokio::time::timeout(Duration::from_secs(30), worker)
        .await
        .expect("the writer stops on shutdown")
        .expect("the writer task does not panic")
        .expect("the writer returns without an error");
    drop(server);
    let _ = std::fs::remove_dir_all(directory);
}

/// A stream deleted and recreated under the same name resets its sequences.
/// The writer keeps its consumer handle across that gap and must read the new
/// stream's creation time before inserting: the previous generation's sequence
/// 1 is already stored, and reusing its dedup token would make ClickHouse drop
/// the new batch while the writer acks it.
#[tokio::test]
async fn a_recreated_stream_is_stored_under_its_own_generation() {
    let Some(clickhouse_url) = required("TURMERIC_CLICKHOUSE_URL") else {
        return;
    };
    let Some(database_url) = required("TURMERIC_DATABASE_URL") else {
        return;
    };
    let directory = std::env::temp_dir().join(format!("turmeric-nats-{}", Uuid::new_v4().simple()));
    let Some(server) = NatsServer::start(&directory) else {
        return;
    };

    let control = Control::connect(&database_url)
        .await
        .expect("connects control");
    control.migrate().await.expect("migrates control");
    let client = turmeric_store::client(&clickhouse_url, "default", "");
    turmeric_store::migrate(&client, &control)
        .await
        .expect("migrates");
    let project = format!("regen-{}", Uuid::new_v4().simple());
    let org = control
        .create_org(
            &format!("org-{}", Uuid::new_v4().simple()),
            "test",
            &Actor::Platform,
        )
        .await
        .expect("creates org");
    control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: project.clone(),
                name: "test".into(),
                ch_project_id: project.clone(),
                origins: vec!["https://app.test".into()],
                settings: ProjectSettings {
                    retention_days: RETENTION_DAYS,
                    ..Default::default()
                },
            },
            &Actor::Platform,
        )
        .await
        .expect("creates project");
    let projects = std::sync::Arc::new(RetentionCache::new(control));

    let nats = async_nats::connect(server.url())
        .await
        .expect("connects to the private NATS");
    let js = async_nats::jetstream::new(nats);
    let settings = StreamSettings {
        replicas: 1,
        duplicate_window: Duration::from_secs(86_400),
        max_age: Duration::from_secs(259_200),
        max_bytes: 3_221_225_472,
    };
    stream::ensure_stream(&js, &settings)
        .await
        .expect("creates the ingest stream");

    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let worker = tokio::spawn(writer::run(
        js.clone(),
        client.clone(),
        WriterSettings {
            consumer_name: format!("ch-writer-regen-{}", Uuid::new_v4().simple()),
            project: None,
            projects,
            metrics: turmeric_telemetry::Metrics::in_memory(),
            object_storage: None,
            symbolicator: test_symbolicator(),
        },
        async move {
            let _ = stopped.changed().await;
        },
    ));

    let subject = ingest_subject(&project, SubjectKind::Events);
    js.publish(
        subject.clone(),
        serde_json::to_vec(&batch(&project, "generation-a"))
            .expect("encodes")
            .into(),
    )
    .await
    .expect("publishes")
    .await
    .expect("acked");
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if stored_events(&client, &project).await >= 1 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the first generation is stored");

    // The writer is idle and polling. Deleting the stream removes its durable
    // consumers and resets sequences; the writer must rebind the same names on
    // the replacement and store the new generation under its own token.
    js.delete_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("deletes the ingest stream");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let replacement = stream::ensure_stream(&js, &settings)
        .await
        .expect("recreates the ingest stream");
    assert_eq!(
        replacement.cached_info().state.last_sequence,
        0,
        "the replacement stream must start its sequences over"
    );

    js.publish(
        subject,
        serde_json::to_vec(&batch(&project, "generation-b"))
            .expect("encodes")
            .into(),
    )
    .await
    .expect("publishes into the new stream")
    .await
    .expect("acked");
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if stored_events(&client, &project).await >= 2 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the new generation is stored, not suppressed by the old token");
    assert!(
        !worker.is_finished(),
        "recreating the stream must not stop the writer"
    );

    let _ = stop.send(true);
    tokio::time::timeout(Duration::from_secs(30), worker)
        .await
        .expect("the writer stops on shutdown")
        .expect("the writer task does not panic")
        .expect("the writer returns without an error");
    drop(server);
    let _ = std::fs::remove_dir_all(directory);
}
