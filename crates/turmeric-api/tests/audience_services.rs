//! Bot taxonomy and test-account filters against real Postgres and ClickHouse
//! (spec §10, §11).
//!
//! Seeded human, crawler and headless rows count exactly under `bots`
//! include, exclude and only, including a row stored before `$bot` existed.
//! The project settings API stores `test_account_filters`, audits the count,
//! and rejects an invalid list as `application/problem+json`. A Trends query
//! with `filter_test_accounts` excludes exactly the matching persons when the
//! flag is true and includes them when it is false. Project B's rules never
//! apply to A.
//!
//! Skips unless the service URLs are set. `TURMERIC_REQUIRE_SERVICES=1` turns
//! a missing URL into a failure.


use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use turmeric_api::ServeSettings;
use turmeric_chaccess::{ReaderFactory, ReaderManifest};
use turmeric_control::{
    Actor, Control, NewApiToken, NewProject, Project, ProjectSettings, Role, Scope,
};
use uuid::Uuid;

const JOB_WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(50);

const CRAWLER: &str = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)";
const HEADLESS: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) HeadlessChrome/120.0.0.0 Safari/537.36";

struct World {
    control: Control,
    admin: clickhouse::Client,
    ch_url: String,
    nats_url: String,
}

struct Tenant {
    org: Uuid,
    id: Uuid,
    ch: String,
    project: Project,
    token: String,
}

struct Server {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<anyhow::Result<()>>,
}

struct Reply {
    status: u16,
    head: String,
    body: Vec<u8>,
}

fn env(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("{name} must be set")
        }
        Err(_) => None,
    }
}

async fn world() -> Option<World> {
    let pg = env("TURMERIC_DATABASE_URL")?;
    let ch_url = env("TURMERIC_CLICKHOUSE_URL")?;
    let nats_url = env("TURMERIC_NATS_URL")?;
    let control = Control::connect(&pg).await.expect("control");
    control.migrate().await.expect("migrate");
    let admin = turmeric_store::client(&ch_url, "default", "");
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("clickhouse schema");
    Some(World {
        control,
        admin,
        ch_url,
        nats_url,
    })
}

async fn tenant(world: &World) -> Tenant {
    let suffix = Uuid::new_v4().simple().to_string();
    let org = world
        .control
        .create_org(&format!("aud-{suffix}"), "Audience", &Actor::Platform)
        .await
        .expect("org");
    let created = world
        .control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: format!("p-{}", &suffix[..12]),
                name: "Audience".into(),
                ch_project_id: format!("a{}", &suffix[..15]),
                origins: vec!["https://audience.test".into()],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .expect("project")
        .project;
    let ch = created.ch_project_id.clone();
    let id = created.id;
    let token = world
        .control
        .create_api_token(
            NewApiToken {
                org: org.id,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: Some(id),
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("token")
        .plaintext;
    Tenant {
        org: org.id,
        id,
        ch,
        project: created,
        token,
    }
}

async fn readers(world: &World, tenants: &[&Tenant]) -> ReaderFactory {
    let mut projects = serde_json::Map::new();
    for tenant in tenants {
        let credentials = turmeric_chaccess::ensure_project(&world.admin, &tenant.project)
            .await
            .expect("reader user");
        projects.insert(tenant.ch.clone(), json!({"password": credentials.password}));
    }
    let document = json!({"projects": projects}).to_string();
    let manifest = ReaderManifest::parse(document.as_bytes()).expect("reader manifest");
    ReaderFactory::new(world.ch_url.clone(), manifest)
}

fn free_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a free port");
    listener.local_addr().expect("local address")
}

async fn start(world: &World, readers: ReaderFactory) -> Server {
    let addr = free_port();
    let (stop, stopped) = oneshot::channel::<()>();
    let settings = ServeSettings {
        listen: addr,
        control: world.control.clone(),
        sdk: None,
        clickhouse: world.admin.clone(),
        readers: Some(readers),
        objects: None,
        kek_lookup: None,
        nats_url: world.nats_url.clone(),
    };
    let task = tokio::spawn(turmeric_api::serve(settings, async move {
        let _ = stopped.await;
    }));
    let started = Instant::now();
    while TcpStream::connect(addr).await.is_err() {
        assert!(!task.is_finished(), "the API exited before it listened");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the API did not listen on {addr}"
        );
        tokio::time::sleep(POLL).await;
    }
    Server { addr, stop, task }
}

impl Server {
    async fn finish(self) {
        let _ = self.stop.send(());
        self.task
            .await
            .expect("the API task joins")
            .expect("serve returns cleanly after shutdown");
    }
}

impl Reply {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }

    fn header(&self, name: &str) -> Option<String> {
        let prefix = format!("{}:", name.to_ascii_lowercase());
        self.head.lines().find_map(|line| {
            line.to_ascii_lowercase()
                .starts_with(&prefix)
                .then(|| line[prefix.len()..].trim().to_owned())
        })
    }
}

async fn send(addr: SocketAddr, method: &str, path: &str, token: &str, body: &str) -> Reply {
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Authorization: Bearer {token}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.write_all(request.as_bytes()).await.expect("write");
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.expect("read");
    let split = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("a response head");
    let head = String::from_utf8_lossy(&raw[..split]).into_owned();
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .expect("a status code");
    Reply {
        status,
        head,
        body: raw[split + 4..].to_vec(),
    }
}

/// One `page_view` at a fixed instant. `properties` and `person` are JSON text.
async fn insert(
    admin: &clickhouse::Client,
    project: &str,
    person: &str,
    properties: &str,
    person_properties: &str,
) {
    admin
        .query(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             SELECT ?, generateUUIDv4(), 'page_view', ?, ?, \
                    toDateTime64('2026-03-29 12:00:00', 3, 'UTC'), ?, ?, \
                    toDateTime('2099-01-01 00:00:00')",
        )
        .bind(project)
        .bind(person)
        .bind(format!("s-{person}"))
        .bind(properties)
        .bind(person_properties)
        .execute()
        .await
        .expect("seed event");
}

fn trends(bots: Option<&str>, filter_test_accounts: bool) -> Value {
    let mut document = json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "interval": "day",
        "insight": {"kind": "trends", "series": [{"source": "event", "name": "page_view", "math": {"type": "total"}}], "display": "line"}
    });
    if let Some(bots) = bots {
        document["bots"] = json!(bots);
    }
    if filter_test_accounts {
        document["filter_test_accounts"] = json!(true);
    }
    document
}

async fn count(server: &Server, tenant: &Tenant, insight: &Value) -> f64 {
    let reply = send(
        server.addr,
        "POST",
        &format!("/api/v1/projects/{}/queries", tenant.id),
        &tenant.token,
        &insight.to_string(),
    )
    .await;
    assert_eq!(reply.status, 202, "{}", reply.text());
    let id = reply.json()["id"].as_str().expect("job id");
    let path = format!("/api/v1/projects/{}/queries/{id}", tenant.id);
    let started = Instant::now();
    loop {
        let reply = send(server.addr, "GET", &path, &tenant.token, "").await;
        let state = reply.json()["state"].as_str().unwrap_or_default().to_owned();
        if reply.status != 200 || state == "succeeded" || state == "failed" {
            assert_eq!(reply.status, 200, "{}", reply.text());
            assert_eq!(state, "succeeded", "{}", reply.text());
            let series = reply.json()["result"]["series"].clone();
            let buckets = series[0]["buckets"].as_array().expect("buckets");
            return buckets.iter().fold(0.0, |sum, bucket| {
                sum + bucket["value"].as_f64().expect("numeric bucket")
            });
        }
        assert!(
            started.elapsed() < JOB_WAIT,
            "query did not settle: {}",
            reply.text()
        );
        tokio::time::sleep(POLL).await;
    }
}

fn person_email(email: &str) -> Value {
    json!({
        "source": "person",
        "key": "email",
        "operator": "is",
        "values": [{"type": "string", "value": email}]
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bots_and_test_accounts_filter_the_guarded_event_read() {
    let Some(world) = world().await else { return };
    let a = tenant(&world).await;
    let b = tenant(&world).await;

    // New rows: ingest's persisted flag. Two humans, one crawler, one headless.
    insert(
        &world.admin,
        &a.ch,
        "human-1",
        &json!({"$bot": false, "$device_type": "desktop"}).to_string(),
        &json!({"email": "ada@example.test"}).to_string(),
    )
    .await;
    insert(
        &world.admin,
        &a.ch,
        "human-2",
        &json!({"$bot": false, "$device_type": "desktop"}).to_string(),
        &json!({"email": "bea@example.test"}).to_string(),
    )
    .await;
    insert(
        &world.admin,
        &a.ch,
        "crawler",
        &json!({"$bot": true, "$device_type": "bot", "$raw_user_agent": CRAWLER}).to_string(),
        "{}",
    )
    .await;
    insert(
        &world.admin,
        &a.ch,
        "headless",
        &json!({"$bot": true, "$device_type": "desktop", "$raw_user_agent": HEADLESS}).to_string(),
        "{}",
    )
    .await;
    // A row ingested before `$bot`: only the woothee device type marks it.
    insert(
        &world.admin,
        &a.ch,
        "legacy-crawler",
        &json!({"$device_type": "bot"}).to_string(),
        "{}",
    )
    .await;
    // A row ingested before `$bot`: only the stored agent marks it.
    insert(
        &world.admin,
        &a.ch,
        "legacy-headless",
        &json!({"$raw_user_agent": HEADLESS}).to_string(),
        "{}",
    )
    .await;
    // The same six shapes on B, plus one human the test-account rule would
    // match if B's settings leaked onto A.
    for (person, properties) in [
        ("human-1", json!({"$bot": false})),
        ("crawler", json!({"$bot": true, "$device_type": "bot"})),
        ("headless", json!({"$bot": true, "$raw_user_agent": HEADLESS})),
        ("legacy-crawler", json!({"$device_type": "bot"})),
        ("legacy-headless", json!({"$raw_user_agent": HEADLESS})),
        ("extra-human", json!({"$bot": false})),
    ] {
        insert(
            &world.admin,
            &b.ch,
            person,
            &properties.to_string(),
            &json!({"email": "ada@example.test"}).to_string(),
        )
        .await;
    }

    let readers = readers(&world, &[&a, &b]).await;
    let server = start(&world, readers.clone()).await;

    // include 6, exclude the two humans, only the four automated rows.
    assert_eq!(count(&server, &a, &trends(None, false)).await, 6.0);
    assert_eq!(count(&server, &a, &trends(Some("include"), false)).await, 6.0);
    assert_eq!(count(&server, &a, &trends(Some("exclude"), false)).await, 2.0);
    assert_eq!(count(&server, &a, &trends(Some("only"), false)).await, 4.0);
    // B's rows stay on B.
    assert_eq!(count(&server, &b, &trends(Some("exclude"), false)).await, 2.0);
    assert_eq!(count(&server, &b, &trends(Some("only"), false)).await, 4.0);

    let project = format!("/api/v1/projects/{}", a.id);
    let current = send(server.addr, "GET", &project, &a.token, "").await;
    assert_eq!(current.status, 200, "{}", current.text());
    let mut settings = current.json()["settings"].clone();
    assert_eq!(settings["test_account_filters"], json!([]));

    let invalid = json!([{
        "source": "event",
        "key": "",
        "operator": "is",
        "values": [{"type": "string", "value": "qa"}]
    }]);
    settings["test_account_filters"] = invalid;
    let rejected = send(
        server.addr,
        "PATCH",
        &project,
        &a.token,
        &json!({"settings": settings}).to_string(),
    )
    .await;
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert_eq!(
        rejected.header("content-type").as_deref(),
        Some("application/problem+json")
    );
    assert!(
        rejected.json()["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("test_account_filters"),
        "{}",
        rejected.text()
    );
    let still = send(server.addr, "GET", &project, &a.token, "").await;
    assert_eq!(still.json()["settings"]["test_account_filters"], json!([]));

    let mut settings = still.json()["settings"].clone();
    settings["test_account_filters"] = json!([person_email("ada@example.test")]);
    let patched = send(
        server.addr,
        "PATCH",
        &project,
        &a.token,
        &json!({"settings": settings}).to_string(),
    )
    .await;
    assert_eq!(patched.status, 204, "{}", patched.text());
    let stored = send(server.addr, "GET", &project, &a.token, "").await;
    assert_eq!(
        stored.json()["settings"]["test_account_filters"],
        json!([person_email("ada@example.test")])
    );

    let audit = send(
        server.addr,
        "GET",
        &format!("/api/v1/orgs/{}/audit?project={}", a.org, a.id),
        &a.token,
        "",
    )
    .await;
    assert_eq!(audit.status, 200, "{}", audit.text());
    let updates: Vec<&Value> = audit
        .json()
        .as_array()
        .expect("audit rows")
        .iter()
        .filter(|row| row["action"] == "project.update")
        .collect();
    assert!(
        updates.iter().any(|row| row["details"]["test_account_filters"] == 1),
        "the stored filter count is audited: {}",
        audit.text()
    );

    // The flag off keeps ada; on drops only ada. B never received A's rule,
    // so the same flag drops nobody there, including B's copy of ada.
    assert_eq!(count(&server, &a, &trends(None, false)).await, 6.0);
    assert_eq!(count(&server, &a, &trends(None, true)).await, 5.0);
    assert_eq!(count(&server, &b, &trends(None, true)).await, 6.0);

    server.finish().await;
}
