//! Insight query jobs over HTTP against real Postgres, NATS and ClickHouse
//! (spec §8.3, §11). Every test starts `turmeric_api::serve` on a TCP port, the
//! same runtime the API role runs, so the runner that executes jobs is the one a
//! deployment starts. Each test gets its own database, so its runner only ever
//! claims its own jobs. Skips unless the service URLs are set;
//! `TURMERIC_REQUIRE_SERVICES=1` turns a missing URL into a failure.

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use chrono::Utc;
use clickhouse::Row;
use serde::Deserialize;
use serde_json::{Value, json};
use sqlx::Connection as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinHandle;
use turmeric_api::ServeSettings;
use turmeric_chaccess::{ReaderFactory, ReaderManifest};
use turmeric_control::{
    Actor, Control, NewApiToken, NewProject, NewQueryJob, Project, ProjectSettings, Role, Scope,
};
use turmeric_query::{AccessSubject, CompileContext, Insight, compile_resolved};
use uuid::Uuid;

/// Provisioning rewrites the shared reader profile, so tests take this lock.
static PROVISION: Mutex<()> = Mutex::const_new(());

/// Rows the slow insight reads. A median over them runs for seconds on the
/// CI sandbox, long enough to act on the query while it is still running.
const SLOW_ROWS: u64 = 20_000_000;
const JOB_WAIT: Duration = Duration::from_secs(120);
const POLL: Duration = Duration::from_millis(100);

struct World {
    control: Control,
    admin: clickhouse::Client,
    ch_url: String,
    db_url: String,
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

#[derive(Deserialize, Row)]
struct Count {
    n: u64,
}

fn env(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if required() => panic!("{name} must be set"),
        Err(_) => None,
    }
}

fn required() -> bool {
    std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1")
}

async fn world() -> Option<World> {
    let pg = env("TURMERIC_DATABASE_URL")?;
    let ch_url = env("TURMERIC_CLICKHOUSE_URL")?;
    let nats_url = env("TURMERIC_NATS_URL")?;
    let name = format!("tqry_{}", Uuid::new_v4().simple());
    let mut admin_pg = sqlx::PgConnection::connect(&pg).await.expect("postgres");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut admin_pg)
        .await
        .expect("create database");
    let mut url = url::Url::parse(&pg).expect("database url");
    url.set_path(&name);
    let control = Control::connect(url.as_str()).await.expect("control");
    control.migrate().await.expect("migrate");
    let admin = turmeric_store::client(&ch_url, "default", "");
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("clickhouse schema");
    Some(World {
        control,
        admin,
        ch_url,
        db_url: url.to_string(),
        nats_url,
    })
}

/// A fresh organisation and project with an owner token pinned to it.
async fn tenant(world: &World, settings: ProjectSettings) -> Tenant {
    let suffix = Uuid::new_v4().simple().to_string();
    let org = world
        .control
        .create_org(&format!("org-{suffix}"), "Queries", &Actor::Platform)
        .await
        .expect("org");
    let created = world
        .control
        .create_project(
            NewProject {
                org_id: org.id,
                slug: format!("p-{}", &suffix[..12]),
                name: "Queries".into(),
                ch_project_id: format!("q{}", &suffix[..15]),
                origins: vec!["https://queries.test".into()],
                settings,
            },
            &Actor::Platform,
        )
        .await
        .expect("project")
        .project;
    let ch = created.ch_project_id.clone();
    let id = created.id;
    let token = issue(world, org.id, Some(id), Scope::ALL.to_vec()).await;
    Tenant {
        org: org.id,
        id,
        ch,
        project: created,
        token,
    }
}

/// Issues a member token of `org` pinned to `project` with exactly `scopes`.
/// A platform token has no access subject, so a result it queued would not be
/// cached; the cache tests need a member.
async fn issue(world: &World, org: Uuid, project: Option<Uuid>, scopes: Vec<Scope>) -> String {
    let suffix = Uuid::new_v4().simple().to_string();
    let member = world
        .control
        .add_member(
            org,
            &format!("user-{suffix}"),
            &format!("user-{suffix}@queries.test"),
            Role::Owner,
            &Actor::Platform,
        )
        .await
        .expect("member");
    world
        .control
        .create_api_token(
            NewApiToken {
                org,
                actor: Actor::Member(member.id),
                scopes,
                project,
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("token")
        .plaintext
}

/// Provisions each tenant's read-only ClickHouse user and mounts its password.
async fn readers(world: &World, tenants: &[&Tenant]) -> ReaderFactory {
    let _guard = PROVISION.lock().await;
    let mut projects = serde_json::Map::new();
    for tenant in tenants {
        let credentials = turmeric_chaccess::ensure_project(&world.admin, &tenant.project)
            .await
            .expect("reader user");
        projects.insert(tenant.ch.clone(), json!({"password": credentials.password}));
    }
    let document = json!({"version": 2, "projects": projects, "restricted": {}}).to_string();
    let manifest = ReaderManifest::parse(document.as_bytes()).expect("reader manifest");
    ReaderFactory::new(world.ch_url.clone(), manifest)
}

fn free_port() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a free port");
    listener.local_addr().expect("local address")
}

/// Starts the API role on a free port and waits until it accepts connections.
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
        nats_options: async_nats::ConnectOptions::new(),
        erasure_window: None,
        jwt_issuers: Vec::new(),
        agent_runtime: Default::default(),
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
    /// Shuts the API role down through its graceful path and checks it exits
    /// cleanly, which stops the runner and the queries it has in flight.
    async fn finish(self) {
        let _ = self.stop.send(());
        let outcome = self.task.await.expect("the API task joins");
        outcome.expect("serve returns cleanly after shutdown");
    }
}

impl Reply {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap_or(Value::Null)
    }

    /// The value of response header `name`, matched case-insensitively.
    fn header(&self, name: &str) -> Option<String> {
        let prefix = format!("{}:", name.to_ascii_lowercase());
        self.head.lines().find_map(|line| {
            line.to_ascii_lowercase()
                .starts_with(&prefix)
                .then(|| line[prefix.len()..].trim().to_owned())
        })
    }
}

/// One HTTP/1.1 request on its own connection, `Connection: close`.
async fn send(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &str,
) -> Reply {
    let mut request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n",
        body.len()
    );
    if let Some(token) = token {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(body);
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    stream.write_all(request.as_bytes()).await.expect("write");
    // The reader profile allows 120s. A limit that fires at that bound still
    // has to come back as a response; a hung connection must not hang the test.
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(180), stream.read_to_end(&mut raw))
        .await
        .expect("the API answered within the reader profile plus headroom")
        .expect("read");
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

fn queries(tenant: &Tenant) -> String {
    format!("/api/v1/projects/{}/queries", tenant.id)
}

fn job_path(tenant: &Tenant, id: &str) -> String {
    format!("{}/{id}", queries(tenant))
}

/// Submits an insight and returns the job id from its 202 response.
async fn submit(server: &Server, tenant: &Tenant, insight: &Value) -> String {
    submit_with(server, tenant, &tenant.token, insight).await
}

/// Polls a job until `done` accepts its reply, and returns that reply.
async fn await_job(
    server: &Server,
    path: &str,
    token: &str,
    done: impl Fn(&Reply) -> bool,
) -> Reply {
    let started = Instant::now();
    loop {
        let reply = send(server.addr, "GET", path, Some(token), "").await;
        if done(&reply) {
            return reply;
        }
        assert!(
            started.elapsed() < JOB_WAIT,
            "{path} did not settle: {} {}",
            reply.status,
            reply.text()
        );
        tokio::time::sleep(POLL).await;
    }
}

fn state(reply: &Reply) -> String {
    reply.json()["state"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

fn trends(event: &str) -> Value {
    json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "interval": "day",
        "insight": {"kind": "trends", "series": [{"source": "event", "name": event, "math": {"type": "total"}}], "display": "line"}
    })
}

/// A median over the `n` property of every `view` event. Exact medians hold
/// every value, so over `SLOW_ROWS` rows the query runs for seconds.
fn slow() -> Value {
    json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "interval": "day",
        "insight": {"kind": "trends", "series": [{"source": "event", "name": "view", "math": {"type": "median", "key": "n"}}], "display": "line"}
    })
}

/// Stores `rows` `view` events for `ch`, each with a numeric `n` property.
/// Inserts in bounded chunks so pushing through `usage_events_mv` and
/// `sessions_mv` stays well within ClickHouse's container memory limit.
async fn seed_views(admin: &clickhouse::Client, ch: &str, rows: u64) {
    const CHUNK: u64 = 1_000_000;
    let mut offset = 0u64;
    while offset < rows {
        let count = (rows - offset).min(CHUNK);
        admin
            .query(&format!(
                "INSERT INTO turmeric.events \
                 (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
                 SELECT '{ch}', generateUUIDv4(), 'view', concat('p', toString(number + {offset})), 's', \
                        toDateTime64('2026-03-29 12:00:00', 3, 'UTC'), \
                        concat('{{\"n\":', toString(number + {offset}), '}}'), '{{}}', toDateTime('2099-01-01 00:00:00') \
                 FROM numbers({count}) \
                 SETTINGS max_insert_block_size = 65536, max_block_size = 65536"
            ))
            .execute()
            .await
            .expect("seed events");
        offset += count;
    }
}

/// Running ClickHouse queries of one project's reader, job attempts only.
async fn running(admin: &clickhouse::Client, user: &str) -> u64 {
    admin
        .query(
            "SELECT count() AS n FROM system.processes \
             WHERE user = {user:String} AND startsWith(query_id, 'turmeric-')",
        )
        .with_setting("param_user", user)
        .fetch_one::<Count>()
        .await
        .expect("system.processes")
        .n
}

/// Whether `system.processes` lists `query_id`.
async fn listed(admin: &clickhouse::Client, query_id: &str) -> bool {
    admin
        .query("SELECT count() AS n FROM system.processes WHERE query_id = {id:String}")
        .with_setting("param_id", query_id)
        .fetch_one::<Count>()
        .await
        .expect("system.processes")
        .n
        > 0
}

async fn wait_for(what: &str, mut holds: impl AsyncFnMut() -> bool) {
    let started = Instant::now();
    while !holds().await {
        assert!(started.elapsed() < JOB_WAIT, "timed out waiting for {what}");
        tokio::time::sleep(POLL).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_submitted_trends_job_succeeds_with_the_library_result() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &tenant.ch, 3).await;
    let readers = readers(&world, &[&tenant]).await;
    let server = start(&world, readers.clone()).await;

    let reply = send(
        server.addr,
        "POST",
        &queries(&tenant),
        Some(&tenant.token),
        &trends("view").to_string(),
    )
    .await;
    assert_eq!(reply.status, 202, "{}", reply.text());
    let id = reply.json()["id"].as_str().expect("job id").to_owned();
    assert_eq!(state(&reply), "queued");
    assert!(
        reply
            .header("location")
            .is_some_and(|location| location.ends_with(&id)),
        "the 202 names the job's location"
    );

    let job = job_path(&tenant, &id);
    let done = await_job(&server, &job, &tenant.token, |reply| {
        reply.status != 200 || state(reply) == "succeeded"
    })
    .await;
    assert_eq!(done.status, 200, "{}", done.text());

    let insight: Insight = serde_json::from_value(trends("view")).expect("insight");
    let reader = readers.project_capability(&tenant.ch).expect("reader");
    let context = CompileContext {
        project_id: &tenant.ch,
        timezone: "UTC",
        now: Utc::now(),
        test_account_filters: &[],
    };
    let expected = compile_resolved(&reader, &insight, context)
        .await
        .expect("compile")
        .execute(&reader)
        .await
        .expect("execute");
    assert_eq!(
        done.json()["result"],
        serde_json::to_value(&expected).expect("result json")
    );
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalid_and_unsupported_insights_are_400_problems_and_queue_nothing() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    let readers = readers(&world, &[&tenant]).await;
    let server = start(&world, readers).await;

    let mut wrong_version = trends("view");
    wrong_version["version"] = json!(2);
    // Retention compiles; group aggregation stays Unsupported while there is no
    // group store, so the document is valid and the compiler refuses it.
    let grouped_retention = json!({
        "version": 1,
        "date_range": {"type": "relative", "count": 7, "unit": "day"},
        "interval": "day",
        "insight": {
            "kind": "retention",
            "start": {"source": "event", "name": "view"},
            "returning": {"source": "event", "name": "view"},
            "unit": "day",
            "aggregation": {"by": "group", "group_type": "company"}
        }
    });
    let missing_definition = json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "interval": "day",
        "insight": {"kind": "trends", "series": [{"source": "virtual_event", "name": "missing", "math": {"type": "total"}}], "display": "line"}
    });
    // Rust-only cleaning syntax is refused at submit: RE2 in ClickHouse would
    // fail the job later, after it was accepted.
    let paths_with = |pattern: &str| {
        json!({
            "version": 1,
            "date_range": {"type": "relative", "count": 7, "unit": "day"},
            "interval": "day",
            "insight": {
                "kind": "paths",
                "direction": "forward",
                "start": {"source": "url", "path": "/"},
                "cleaning": [{"pattern": pattern, "alias": "x"}],
                "max_steps": 5
            }
        })
    };
    let cases = [
        ("not json".to_owned(), "invalid-json"),
        (wrong_version.to_string(), "unsupported-version"),
        (grouped_retention.to_string(), "unsupported-feature"),
        (missing_definition.to_string(), "unknown-definition"),
        (
            paths_with("(?x) /user/ ([0-9]+)").to_string(),
            "path-pattern",
        ),
        (paths_with(r"/user/\u0031").to_string(), "path-pattern"),
    ];
    for (body, code) in cases {
        let reply = send(
            server.addr,
            "POST",
            &queries(&tenant),
            Some(&tenant.token),
            &body,
        )
        .await;
        assert_eq!(reply.status, 400, "{code}: {}", reply.text());
        assert_eq!(
            reply.header("content-type").as_deref(),
            Some("application/problem+json"),
            "{code}"
        );
        let problem = reply.json();
        assert_eq!(problem["type"], format!("urn:turmeric:insight:{code}"));
        assert_eq!(problem["code"], code);
        assert_eq!(problem["status"], 400);
    }

    let mut conn = sqlx::PgConnection::connect(&world.db_url)
        .await
        .expect("postgres");
    let jobs: i64 = sqlx::query_scalar("SELECT count(*) FROM query_jobs WHERE project_id = $1")
        .bind(tenant.id)
        .fetch_one(&mut conn)
        .await
        .expect("job count");
    assert_eq!(jobs, 0, "a rejected insight never becomes a job");
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_slow_query_leaves_system_processes_and_stays_cancelled() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &tenant.ch, SLOW_ROWS).await;
    let readers = readers(&world, &[&tenant]).await;
    let server = start(&world, readers).await;
    let user = turmeric_chaccess::user_name(&tenant.ch).expect("reader user");

    let id = submit(&server, &tenant, &slow()).await;
    let job = job_path(&tenant, &id);
    wait_for("the slow query to run", async || {
        running(&world.admin, &user).await >= 1
    })
    .await;

    let cancelled = send(server.addr, "DELETE", &job, Some(&tenant.token), "").await;
    assert_eq!(cancelled.status, 204, "{}", cancelled.text());
    wait_for(
        "the cancelled query to leave system.processes",
        async || running(&world.admin, &user).await == 0,
    )
    .await;

    tokio::time::sleep(Duration::from_secs(2)).await;
    let after = send(server.addr, "GET", &job, Some(&tenant.token), "").await;
    assert_eq!(after.status, 200, "{}", after.text());
    assert_eq!(state(&after), "cancelled");
    assert!(
        after.json().get("result").is_none(),
        "a cancelled job has no result"
    );

    let again = send(server.addr, "DELETE", &job, Some(&tenant.token), "").await;
    assert_eq!(again.status, 204, "cancelling a cancelled job is a no-op");
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_project_cap_holds_and_another_projects_job_is_served() {
    let Some(world) = world().await else { return };
    let capped = tenant(
        &world,
        ProjectSettings {
            max_concurrent_queries: 1,
            ..ProjectSettings::default()
        },
    )
    .await;
    let other = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &capped.ch, SLOW_ROWS).await;
    seed_views(&world.admin, &other.ch, 5).await;
    let readers = readers(&world, &[&capped, &other]).await;
    let server = start(&world, readers).await;
    let user = turmeric_chaccess::user_name(&capped.ch).expect("reader user");

    let first = submit(&server, &capped, &slow()).await;
    let second = submit(&server, &capped, &slow()).await;
    let small = submit(&server, &other, &trends("view")).await;

    let started = Instant::now();
    loop {
        let running = running(&world.admin, &user).await;
        assert!(
            running <= 1,
            "the capped project runs {running} queries; its cap is 1"
        );
        let reply = send(
            server.addr,
            "GET",
            &job_path(&other, &small),
            Some(&other.token),
            "",
        )
        .await;
        assert_eq!(reply.status, 200, "{}", reply.text());
        if state(&reply) == "succeeded" {
            let waiting = send(
                server.addr,
                "GET",
                &job_path(&capped, &second),
                Some(&capped.token),
                "",
            )
            .await;
            assert_ne!(
                state(&waiting),
                "succeeded",
                "the capped project's second job finished before the other project's job was served"
            );
            break;
        }
        assert!(
            started.elapsed() < JOB_WAIT,
            "the other project's job was never served"
        );
        tokio::time::sleep(POLL).await;
    }

    for id in [&first, &second] {
        let _ = send(
            server.addr,
            "DELETE",
            &job_path(&capped, id),
            Some(&capped.token),
            "",
        )
        .await;
    }
    wait_for("the capped project to hold no query", async || {
        running(&world.admin, &user).await == 0
    })
    .await;
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crashed_runners_lease_expires_and_its_job_recovers() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &tenant.ch, 3).await;
    let readers = readers(&world, &[&tenant]).await;

    let member = world
        .control
        .add_member(
            tenant.org,
            "crash",
            "crash@example.test",
            Role::Viewer,
            &Actor::Platform,
        )
        .await
        .expect("member");
    let job = world
        .control
        .enqueue_query_job(NewQueryJob {
            project_id: tenant.id,
            principal: format!("member:{}", member.id),
            insight: trends("view"),
        })
        .await
        .expect("enqueue");
    // The crashed runner leases the job, starts its query and then stops:
    // it never renews or completes the lease.
    let lease = world
        .control
        .claim_query_job("crashed-runner", Duration::from_secs(1))
        .await
        .expect("claim")
        .expect("a lease");
    let crashed = lease.query_id.clone();
    let admin = world.admin.clone();
    let query = crashed.clone();
    tokio::spawn(async move {
        let _ = admin
            .query("SELECT sum(sipHash64(number)) FROM numbers(100000000000) FORMAT Null")
            .with_setting("query_id", query)
            .execute()
            .await;
    });
    wait_for("the crashed query to run", async || {
        listed(&world.admin, &crashed).await
    })
    .await;

    let server = start(&world, readers).await;
    let path = job_path(&tenant, &job.id.to_string());
    let done = await_job(&server, &path, &tenant.token, |reply| {
        reply.status != 200 || state(reply) == "succeeded"
    })
    .await;
    assert_eq!(done.status, 200, "{}", done.text());
    assert!(
        !listed(&world.admin, &crashed).await,
        "the crashed attempt's query was killed"
    );
    let recovered = world
        .control
        .query_job(tenant.id, job.id)
        .await
        .expect("job");
    assert_eq!(
        recovered.attempts, 2,
        "the expired lease was re-leased once"
    );
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_projects_token_gets_404_for_a_job() {
    let Some(world) = world().await else { return };
    let a = tenant(&world, ProjectSettings::default()).await;
    let b = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &a.ch, 3).await;
    seed_views(&world.admin, &b.ch, 3).await;
    let readers = readers(&world, &[&a, &b]).await;
    let server = start(&world, readers).await;

    let id = submit(&server, &a, &trends("view")).await;
    let foreign = send(server.addr, "GET", &job_path(&a, &id), Some(&b.token), "").await;
    assert_eq!(foreign.status, 404, "B reads A's job through A's path");
    let foreign = send(
        server.addr,
        "DELETE",
        &job_path(&a, &id),
        Some(&b.token),
        "",
    )
    .await;
    assert_eq!(foreign.status, 404, "B cancels A's job through A's path");
    let under_b = send(server.addr, "GET", &job_path(&b, &id), Some(&b.token), "").await;
    assert_eq!(under_b.status, 404, "B reads A's job through B's path");
    let under_b = send(
        server.addr,
        "DELETE",
        &job_path(&b, &id),
        Some(&b.token),
        "",
    )
    .await;
    assert_eq!(under_b.status, 404, "B cancels A's job through B's path");

    // A's job is still A's: it finishes, rather than being cancelled.
    let own = await_job(&server, &job_path(&a, &id), &a.token, |reply| {
        reply.status != 200 || state(reply) == "succeeded"
    })
    .await;
    assert_eq!(own.status, 200, "{}", own.text());
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_limit_violation_is_a_failed_problem() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &tenant.ch, 5).await;
    let readers = readers(&world, &[&tenant]).await;
    let user = turmeric_chaccess::user_name(&tenant.ch).expect("reader user");
    // One row is the most this project's reader may scan. The shared profile's
    // billion-row cap is out of reach for a small fixture.
    world
        .admin
        .query(&format!("ALTER USER {user} SETTINGS max_rows_to_read = 1"))
        .execute()
        .await
        .expect("scan cap");
    let server = start(&world, readers).await;

    let id = submit(&server, &tenant, &trends("view")).await;
    let failed = await_job(&server, &job_path(&tenant, &id), &tenant.token, |reply| {
        reply.status != 200
    })
    .await;
    assert_eq!(failed.status, 422, "{}", failed.text());
    assert_eq!(
        failed.header("content-type").as_deref(),
        Some("application/problem+json")
    );
    let problem = failed.json();
    assert_eq!(problem["type"], "urn:turmeric:query-job:scan_limit");
    assert_eq!(problem["code"], "scan_limit");
    assert_eq!(problem["status"], 422);
    assert!(
        !problem["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("view"),
        "the problem quotes neither the insight nor the SQL"
    );
    server.finish().await;
}

/// An unlimited breakdown whose labels make the compact result cross 1 MiB
/// fails as `result_too_large`. The same server then stores an ordinary
/// trends result, so the refusal released the attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_oversized_breakdown_fails_and_a_later_query_succeeds() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    // Each series is one JSON object around the label. 20k labels of 64
    // characters are past 1 MiB of compact JSON and far under the funnel
    // entry cap, so this is the byte bound, not the step-entry bound.
    let rows: u64 = 20_000;
    let label = "p".repeat(64);
    world
        .admin
        .query(&format!(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             SELECT '{ch}', generateUUIDv4(), 'view', concat('who', toString(number)), 's', \
                    toDateTime64('2026-03-29 12:00:00', 3, 'UTC'), \
                    concat('{{\"plan\":\"{label}', toString(number), '\"}}'), '{{}}', \
                    toDateTime('2099-01-01 00:00:00') \
             FROM numbers({rows})",
            ch = tenant.ch,
        ))
        .execute()
        .await
        .expect("seed breakdown");
    let readers = readers(&world, &[&tenant]).await;
    let server = start(&world, readers).await;
    let wide = json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "interval": "day",
        "insight": {
            "kind": "trends",
            "series": [{"source": "event", "name": "view", "math": {"type": "total"}}],
            "display": "line",
            "breakdown": {"by": "event", "key": "plan"}
        }
    });
    let id = submit(&server, &tenant, &wide).await;
    let failed = await_job(&server, &job_path(&tenant, &id), &tenant.token, |reply| {
        reply.status != 200
    })
    .await;
    assert_eq!(failed.status, 422, "{}", failed.text());
    assert_eq!(
        failed.header("content-type").as_deref(),
        Some("application/problem+json")
    );
    let problem = failed.json();
    assert_eq!(problem["type"], "urn:turmeric:query-job:result_too_large");
    assert_eq!(problem["code"], "result_too_large");
    assert_eq!(problem["status"], 422);
    let detail = problem["detail"].as_str().unwrap_or_default();
    assert!(!detail.contains("plan") && !detail.contains(&label));

    seed_views(&world.admin, &tenant.ch, 3).await;
    let ordinary = submit(&server, &tenant, &trends("view")).await;
    let done = await_job(
        &server,
        &job_path(&tenant, &ordinary),
        &tenant.token,
        |reply| reply.status != 200 || state(reply) == "succeeded",
    )
    .await;
    assert_eq!(done.status, 200, "{}", done.text());
    assert_eq!(state(&done), "succeeded");
    server.finish().await;
}

/// A path whose short labels make the compact result cross the 1 MiB job cap.
/// The labels stay far under the 1024-byte label guard and the session count
/// under the 1000-step and 100k-row guards, so the refusal is the result
/// budget. The problem carries no node, edge or label, and the same server
/// then stores an ordinary path, so the refusal released the attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_oversized_path_fails_and_a_later_query_succeeds() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    // One session per distinct second step. A 17-byte label puts the label
    // bytes at 6 + 2*17 per session (the first target and the second label),
    // under the 256 KiB label budget, while the node and its edge for each
    // distinct step put the compact result over 1 MiB. 6_300 sessions are
    // under the 1000-step and 100k-row guards.
    let sessions: u64 = 6_300;
    let label = "p".repeat(12);
    world
        .admin
        .query(&format!(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             SELECT '{ch}', generateUUIDv4(), '$pageview', concat('who', toString(number)), \
                    concat('s', toString(number)), \
                    toDateTime64('2026-03-29 12:00:00', 3, 'UTC'), \
                    '{{\"$pathname\":\"/start\"}}', '{{}}', \
                    toDateTime('2099-01-01 00:00:00') \
             FROM numbers({sessions})",
            ch = tenant.ch,
        ))
        .execute()
        .await
        .expect("seed path starts");
    world
        .admin
        .query(&format!(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             SELECT '{ch}', generateUUIDv4(), '$pageview', concat('who', toString(number)), \
                    concat('s', toString(number)), \
                    toDateTime64('2026-03-29 12:00:01', 3, 'UTC'), \
                    concat('{{\"$pathname\":\"/{label}', leftPad(toString(number), 4, '0'), '\"}}'), '{{}}', \
                    toDateTime('2099-01-01 00:00:00') \
             FROM numbers({sessions})",
            ch = tenant.ch,
        ))
        .execute()
        .await
        .expect("seed path steps");
    let readers = readers(&world, &[&tenant]).await;
    let server = start(&world, readers).await;
    let wide = json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "interval": "day",
        "insight": {"kind": "paths", "direction": "forward", "start": {"source": "url", "path": "/start"}, "max_steps": 2}
    });
    let id = submit(&server, &tenant, &wide).await;
    let failed = await_job(&server, &job_path(&tenant, &id), &tenant.token, |reply| {
        reply.status != 200
    })
    .await;
    assert_eq!(failed.status, 422, "{}", failed.text());
    assert_eq!(
        failed.header("content-type").as_deref(),
        Some("application/problem+json")
    );
    let problem = failed.json();
    assert_eq!(problem["type"], "urn:turmeric:query-job:result_too_large");
    assert_eq!(problem["code"], "result_too_large");
    assert_eq!(problem["status"], 422);
    let detail = problem["detail"].as_str().unwrap_or_default();
    assert!(
        !detail.contains("nodes") && !detail.contains("edges") && !detail.contains(&label),
        "the problem carries no partial graph: {detail}"
    );

    // The wide graph is still stored, so the recovery job anchors on a label
    // no session has. It compiles and executes through the same runner and
    // returns the empty path, which is under the cap.
    let ordinary = json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "interval": "day",
        "insight": {"kind": "paths", "direction": "forward", "start": {"source": "url", "path": "/absent"}, "max_steps": 1}
    });
    let later = submit(&server, &tenant, &ordinary).await;
    let done = await_job(
        &server,
        &job_path(&tenant, &later),
        &tenant.token,
        |reply| reply.status != 200 || state(reply) == "succeeded",
    )
    .await;
    assert_eq!(done.status, 200, "{}", done.text());
    assert_eq!(state(&done), "succeeded");
    let result = &done.json()["result"];
    assert!(result["nodes"].is_array(), "the later job stores its path");
    assert!(result["edges"].is_array());
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn query_scopes_gate_submission_and_cancellation() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &tenant.ch, 3).await;
    let readers = readers(&world, &[&tenant]).await;
    let server = start(&world, readers).await;
    let without = issue(
        &world,
        tenant.org,
        Some(tenant.id),
        vec![Scope::ProjectsRead, Scope::EventsRead],
    )
    .await;
    let read_only = issue(&world, tenant.org, Some(tenant.id), vec![Scope::QueryRead]).await;

    let refused = send(
        server.addr,
        "POST",
        &queries(&tenant),
        Some(&without),
        &trends("view").to_string(),
    )
    .await;
    assert_eq!(refused.status, 403, "submission needs query:read");

    let id = submit_with(&server, &tenant, &read_only, &trends("view")).await;
    let path = job_path(&tenant, &id);
    let refused = send(server.addr, "DELETE", &path, Some(&read_only), "").await;
    assert_eq!(refused.status, 403, "cancellation needs query:write");
    let done = await_job(&server, &path, &read_only, |reply| {
        reply.status != 200 || state(reply) == "succeeded"
    })
    .await;
    assert_eq!(done.status, 200, "{}", done.text());
    server.finish().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_insight_hits_without_a_new_clickhouse_query() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &tenant.ch, 3).await;
    // The seed is a direct insert, not the writer, so it does not move the
    // mark. Move it once so the test observes the generation the writer uses.
    world
        .control
        .advance_data_mark(tenant.id, turmeric_control::DataMark::Events)
        .await
        .expect("mark");
    let readers = readers(&world, &[&tenant]).await;
    let server = start(&world, readers).await;

    let insight = trends("view");
    let first = submit(&server, &tenant, &insight).await;
    let done = await_job(
        &server,
        &job_path(&tenant, &first),
        &tenant.token,
        |reply| reply.status != 200 || state(reply) == "succeeded",
    )
    .await;
    assert_eq!(done.json()["cache"], "miss", "{}", done.text());
    let result = done.json()["result"].clone();
    let before = reader_queries(&world.admin, &reader_user(&tenant.ch)).await;

    let again = send(
        server.addr,
        "POST",
        &queries(&tenant),
        Some(&tenant.token),
        &insight.to_string(),
    )
    .await;
    assert_eq!(again.status, 200, "{}", again.text());
    assert_eq!(again.json()["cache"], "hit");
    assert_eq!(again.json()["result"], result);
    assert!(again.json().get("id").is_none(), "a hit queues no job");
    let after = reader_queries(&world.admin, &reader_user(&tenant.ch)).await;
    assert_eq!(after, before, "a hit runs no new reader query");
    server.finish().await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_member_of_the_same_project_does_not_hit() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &tenant.ch, 3).await;
    world
        .control
        .advance_data_mark(tenant.id, turmeric_control::DataMark::Events)
        .await
        .expect("mark");
    let readers = readers(&world, &[&tenant]).await;
    let server = start(&world, readers).await;
    let insight = trends("view");
    let first = submit(&server, &tenant, &insight).await;
    let done = await_job(
        &server,
        &job_path(&tenant, &first),
        &tenant.token,
        |reply| reply.status != 200 || state(reply) == "succeeded",
    )
    .await;
    assert_eq!(done.json()["cache"], "miss", "{}", done.text());

    let other = issue(&world, tenant.org, Some(tenant.id), Scope::ALL.to_vec()).await;
    let again = send(
        server.addr,
        "POST",
        &queries(&tenant),
        Some(&other),
        &insight.to_string(),
    )
    .await;
    assert_eq!(again.status, 202, "{}", again.text());
    let id = again.json()["id"]
        .as_str()
        .expect("a miss queues a job")
        .to_owned();
    let second = await_job(&server, &job_path(&tenant, &id), &other, |reply| {
        reply.status != 200 || state(reply) == "succeeded"
    })
    .await;
    assert_eq!(second.json()["cache"], "miss");
    assert_eq!(second.json()["result"], done.json()["result"]);
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_event_and_a_definition_change_miss() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &tenant.ch, 1).await;
    world
        .control
        .advance_data_mark(tenant.id, turmeric_control::DataMark::Events)
        .await
        .expect("mark");
    let readers = readers(&world, &[&tenant]).await;
    let server = start(&world, readers).await;
    let insight = trends("view");
    let first = submit(&server, &tenant, &insight).await;
    let done = await_job(
        &server,
        &job_path(&tenant, &first),
        &tenant.token,
        |reply| state(reply) == "succeeded",
    )
    .await;
    let cached = done.json()["result"].clone();

    // Earlier than the seeded row, still inside the absolute window, so a
    // watermark of the maximum timestamp would not move and the total does.
    seed_one(&world.admin, &tenant.ch, "2026-03-29 00:00:00").await;
    world
        .control
        .advance_data_mark(tenant.id, turmeric_control::DataMark::Events)
        .await
        .expect("late mark");
    let late = submit(&server, &tenant, &insight).await;
    let late = await_job(&server, &job_path(&tenant, &late), &tenant.token, |reply| {
        state(reply) == "succeeded"
    })
    .await;
    assert_eq!(late.json()["cache"], "miss");
    assert_ne!(
        late.json()["result"],
        cached,
        "the late event changes the total"
    );

    // A definition the insight does not name leaves the key, and the hit, alone.
    world
        .control
        .put_definition(
            tenant.id,
            turmeric_control::DefinitionKind::VirtualEvents,
            &turmeric_control::Reference::parse("unused"),
            turmeric_control::DefinitionPut {
                definition: json!({"matchers": [{"event": "other"}]}),
                rows: Default::default(),
                managed_by: None,
            },
            &turmeric_control::Precondition::default(),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("unused definition");
    let untouched = send(
        server.addr,
        "POST",
        &queries(&tenant),
        Some(&tenant.token),
        &insight.to_string(),
    )
    .await;
    assert_eq!(untouched.json()["cache"], "hit");

    let settings = ProjectSettings {
        timezone: "Europe/Berlin".into(),
        ..ProjectSettings::default()
    };
    world
        .control
        .patch_project(
            tenant.id,
            turmeric_control::ProjectPatch {
                settings: Some(settings),
                ..turmeric_control::ProjectPatch::default()
            },
            &turmeric_control::Precondition::unconditional(),
            &turmeric_control::Actor::Platform,
        )
        .await
        .expect("timezone");
    let moved = submit(&server, &tenant, &insight).await;
    let moved = await_job(
        &server,
        &job_path(&tenant, &moved),
        &tenant.token,
        |reply| state(reply) == "succeeded",
    )
    .await;
    assert_eq!(
        moved.json()["cache"],
        "miss",
        "a timezone change is a new key"
    );

    server.finish().await;
}

/// The composed path: a live hit, then an ordinary event older than the stored
/// row is stored by the real writer with no person mapping, and the next
/// submission misses with the changed result. Nothing calls
/// `advance_data_mark`, and the wait is the writer's, not the entry TTL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_real_late_ingest_misses_the_live_entry_before_its_ttl() {
    use futures_util::StreamExt as _;

    let Some(world) = world().await else { return };
    // The real writer sets `expire_at` from the project's retention (30 days
    // by default), and the events table applies its TTL when the part is
    // written, so an event at 2026-03-29 would be stored already expired. A
    // long retention keeps this late row readable; the seeded rows carry
    // their own 2099 `expire_at`.
    let project_settings = ProjectSettings {
        retention_days: 10_000,
        ..ProjectSettings::default()
    };
    let tenant = tenant(&world, project_settings).await;
    let readers = readers(&world, &[&tenant]).await;
    seed_views(&world.admin, &tenant.ch, 1).await;
    let server = start(&world, readers).await;
    let insight = trends("view");

    let first = submit(&server, &tenant, &insight).await;
    let done = await_job(
        &server,
        &job_path(&tenant, &first),
        &tenant.token,
        |reply| reply.status != 200 || state(reply) == "succeeded",
    )
    .await;
    assert_eq!(done.json()["cache"], "miss", "{}", done.text());
    let cached = done.json()["result"].clone();
    let again = send(
        server.addr,
        "POST",
        &queries(&tenant),
        Some(&tenant.token),
        &insight.to_string(),
    )
    .await;
    assert_eq!(again.json()["cache"], "hit", "the live entry");

    // An ordinary batch: one event at 00:00, earlier than the seeded 12:00,
    // with an anonymous distinct_id, so no person mapping is written.
    let ts: chrono::DateTime<Utc> = "2026-03-29T00:00:00Z".parse().expect("timestamp");
    let batch = turmeric_protocol::ingested::IngestedBatch {
        batch_id: format!("late-{}", Uuid::new_v4().simple()),
        project_id: tenant.ch.clone(),
        received_at: ts,
        sent_at: ts,
        skew_ms: 0,
        attempt: 1,
        token_session_id: "s".into(),
        token_user: None,
        events: vec![turmeric_protocol::ingested::IngestedEvent {
            uuid: Uuid::new_v4(),
            event: "view".into(),
            distinct_id: "late-real".into(),
            session_id: "s".into(),
            client_ts: ts,
            ts,
            properties: serde_json::Map::new(),
            groups: Default::default(),
            release: String::new(),
            trace_id: String::new(),
            span_id: String::new(),
        }],
    };
    let js = async_nats::jetstream::new(async_nats::connect(&world.nats_url).await.expect("nats"));
    // The pipeline's ingest role creates the stream in production; this test
    // publishes and stores directly, so it creates the same name and subject
    // space itself.
    js.get_or_create_stream(async_nats::jetstream::stream::Config {
        name: turmeric_protocol::STREAM_NAME.to_owned(),
        subjects: vec!["turmeric.ingest.>".to_owned()],
        ..Default::default()
    })
    .await
    .expect("the ingest stream exists");
    let subject =
        turmeric_protocol::ingest_subject(&tenant.ch, turmeric_protocol::SubjectKind::Events);
    let payload = serde_json::to_vec(&batch).expect("encodes");
    js.publish(subject.clone(), payload.into())
        .await
        .expect("publishes")
        .await
        .expect("the stream stores it");
    let stream = js
        .get_stream(turmeric_protocol::STREAM_NAME)
        .await
        .expect("stream");
    let created_nanos = stream.cached_info().created.unix_timestamp_nanos();
    let consumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            durable_name: Some(format!("late-{}", Uuid::new_v4().simple())),
            filter_subject: subject,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            ..Default::default()
        })
        .await
        .expect("consumer");
    let mut messages = consumer.messages().await.expect("messages");
    let message = messages.next().await.expect("a delivery").expect("ok");
    let settings = turmeric_store::writer::WriterSettings {
        consumer_name: format!("late-{}", Uuid::new_v4().simple()),
        project: Some(tenant.ch.clone()),
        projects: std::sync::Arc::new(turmeric_control::RetentionCache::new(world.control.clone())),
        metrics: turmeric_telemetry::Metrics::in_memory(),
        object_storage: None,
        symbolicator: std::sync::Arc::new(tokio::sync::Mutex::new(
            turmeric_symbolicate::Symbolicator::new(
                turmeric_symbolicate::DEFAULT_CACHE_BYTES,
                turmeric_telemetry::Metrics::in_memory(),
            ),
        )),
    };
    // `store`, not `deliver`: a failed insert is a Nak, which `deliver`
    // settles and reports as success. The disposition makes the insert
    // result the test's assertion.
    let settled = turmeric_store::writer::store(&world.admin, &settings, created_nanos, &message)
        .await
        .expect("the real writer stores the batch");
    assert_eq!(
        settled,
        turmeric_store::writer::Disposition::Ack,
        "the batch is stored, not queued for redelivery"
    );

    let late = submit(&server, &tenant, &insight).await;
    let late = await_job(&server, &job_path(&tenant, &late), &tenant.token, |reply| {
        reply.status != 200 || state(reply) == "succeeded"
    })
    .await;
    assert_eq!(
        late.json()["cache"],
        "miss",
        "the writer's mark moved the key"
    );
    assert_ne!(
        late.json()["result"],
        cached,
        "the older event changes the total"
    );
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_project_never_hits_another_projects_entry() {
    let Some(world) = world().await else { return };
    let first = tenant(&world, ProjectSettings::default()).await;
    let second = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &first.ch, 2).await;
    seed_views(&world.admin, &second.ch, 5).await;
    for tenant in [&first, &second] {
        world
            .control
            .advance_data_mark(tenant.id, turmeric_control::DataMark::Events)
            .await
            .expect("mark");
    }
    let readers = readers(&world, &[&first, &second]).await;
    let server = start(&world, readers).await;
    let insight = trends("view");
    let a = submit(&server, &first, &insight).await;
    let a = await_job(&server, &job_path(&first, &a), &first.token, |reply| {
        state(reply) == "succeeded"
    })
    .await;
    let b = submit(&server, &second, &insight).await;
    let b = await_job(&server, &job_path(&second, &b), &second.token, |reply| {
        state(reply) == "succeeded"
    })
    .await;
    assert_eq!(b.json()["cache"], "miss");
    assert_ne!(a.json()["result"], b.json()["result"]);
    server.finish().await;
}

fn reader_user(ch: &str) -> String {
    format!("turmeric_ro_{ch}")
}

/// Insight queries `user` currently has running. A hit returns before the
/// runner claims a job, so the count around the second submission is zero
/// and ClickHouse received nothing for it. `system.query_log` is not read:
/// the server can be built without it.
async fn reader_queries(admin: &clickhouse::Client, user: &str) -> u64 {
    admin
        .query(
            "SELECT count() AS n FROM system.processes \
             WHERE user = {user:String} AND startsWith(query_id, 'turmeric-')",
        )
        .with_setting("param_user", user)
        .fetch_one::<Count>()
        .await
        .expect("system.processes")
        .n
}

async fn seed_one(admin: &clickhouse::Client, ch: &str, ts: &str) {
    admin
        .query(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             VALUES ({project:String}, generateUUIDv4(), 'view', 'late', 's', \
                     toDateTime64({ts:String}, 3, 'UTC'), '{}', '{}', toDateTime('2099-01-01 00:00:00'))",
        )
        .with_setting("param_project", ch)
        .with_setting("param_ts", ts)
        .execute()
        .await
        .expect("seed one event");
}

#[test]
fn the_byte_cap_evicts_the_least_recently_used_entry() {
    let cache = turmeric_api::query_cache::Cache::new();
    let project = Uuid::new_v4();
    let marks = turmeric_control::DataMarks::default();
    let filler = json!({"value": "a".repeat(turmeric_api::query_cache::CAPACITY_BYTES / 2)});
    let small = json!({"value": "kept"});
    let oldest = cache_key("oldest");
    let recent = cache_key("recent");
    let incoming = cache_key("incoming");
    assert!(cache.insert(&oldest, project, marks, &filler));
    assert!(cache.insert(&recent, project, marks, &small));
    assert!(matches!(
        cache.get(&recent, marks),
        turmeric_api::query_cache::Lookup::Hit(_)
    ));
    assert!(cache.insert(&incoming, project, marks, &filler));
    assert!(matches!(
        cache.get(&oldest, marks),
        turmeric_api::query_cache::Lookup::Miss
    ));
    assert!(matches!(
        cache.get(&recent, marks),
        turmeric_api::query_cache::Lookup::Hit(_)
    ));
    assert!(cache.retained_bytes() <= turmeric_api::query_cache::CAPACITY_BYTES);
}

fn cache_key(name: &str) -> turmeric_query::CacheKey {
    let insight: Insight = serde_json::from_value(trends(name)).expect("insight");
    turmeric_query::cache_key(
        &insight,
        Uuid::nil(),
        "UTC",
        &turmeric_query::DefinitionVersions::default(),
        &turmeric_query::test_authority(),
        turmeric_query::DataMarks::default(),
        Utc::now(),
    )
}

async fn submit_with(server: &Server, tenant: &Tenant, token: &str, insight: &Value) -> String {
    let reply = send(
        server.addr,
        "POST",
        &queries(tenant),
        Some(token),
        &insight.to_string(),
    )
    .await;
    assert_eq!(reply.status, 202, "submit: {}", reply.text());
    reply.json()["id"]
        .as_str()
        .expect("the 202 names the job")
        .to_owned()
}

fn sql_path(tenant: &Tenant) -> String {
    format!("/api/v1/projects/{}/sql", tenant.id)
}

/// Raw SQL runs as the mounted project reader (spec §11). Project A counts only
/// its own rows, a write is ClickHouse's readonly refusal, a second statement
/// never reaches ClickHouse, a missing scope is 403, another project's id is
/// 404, and a statement past the reader profile's execution time is a problem.
/// The refusal body quotes neither the statement nor a literal in it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn raw_sql_runs_as_the_project_reader() {
    let Some(world) = world().await else { return };
    let a = tenant(&world, ProjectSettings::default()).await;
    let b = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &a.ch, 3).await;
    seed_views(&world.admin, &b.ch, 7).await;
    let readers = readers(&world, &[&a, &b]).await;
    let server = start(&world, readers).await;

    let counted = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        r#"{"sql":"SELECT count() AS n FROM turmeric.events"}"#,
    )
    .await;
    assert_eq!(counted.status, 200, "{}", counted.text());
    let body = counted.json();
    assert_eq!(body["columns"][0]["name"], "n");
    assert_eq!(body["rows"][0]["n"], 3, "A sees only its own events");

    let empty = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        r#"{"sql":"SELECT 1 AS z, 2 AS a WHERE 0"}"#,
    )
    .await;
    assert_eq!(empty.status, 200, "{}", empty.text());
    assert_eq!(empty.json()["columns"][0]["name"], "z");
    assert_eq!(empty.json()["columns"][1]["name"], "a");
    assert_eq!(empty.json()["rows"], json!([]));

    let ordered = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        r#"{"sql":"SELECT 1 AS z, 2 AS a"}"#,
    )
    .await;
    assert_eq!(ordered.status, 200, "{}", ordered.text());
    assert_eq!(ordered.json()["columns"][0]["name"], "z");
    assert_eq!(ordered.json()["columns"][1]["name"], "a");

    let capped = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        r#"{"sql":"SELECT number FROM numbers(10001)"}"#,
    )
    .await;
    assert_eq!(capped.status, 422, "{}", capped.text());
    assert_eq!(capped.json()["title"], "Query result too large");
    assert_eq!(capped.json()["status"], 422);

    let wide = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        r#"{"sql":"SELECT repeat('x', 1000000) AS s FROM numbers(9)"}"#,
    )
    .await;
    assert_eq!(wide.status, 422, "{}", wide.text());
    assert_eq!(wide.json()["title"], "Query result too large");

    let literal = "https://example.test/?id=1";
    let marked = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        &format!(r#"{{"sql":"SELECT '{literal}' AS url"}}"#),
    )
    .await;
    assert_eq!(marked.status, 200, "{}", marked.text());
    assert_eq!(marked.json()["rows"][0]["url"], literal);

    let array = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        r#"{"sql":"SELECT [']', ';'] AS items"}"#,
    )
    .await;
    assert_eq!(array.status, 200, "{}", array.text());

    let view = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        r#"{"sql":"SELECT project_id FROM turmeric.usage_events_mv"}"#,
    )
    .await;
    assert_eq!(view.status, 400, "{}", view.text());
    assert_eq!(view.json()["code"], "readonly");

    let hostile = "secret-literal-9f3a";
    let written = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        &format!(r#"{{"sql":"INSERT INTO turmeric.events (project_id) VALUES ('{hostile}')"}}"#),
    )
    .await;
    assert_eq!(written.status, 400, "{}", written.text());
    let problem = written.json();
    assert_eq!(problem["code"], "readonly");
    assert_eq!(problem["type"], "urn:turmeric:sql:readonly");
    assert_eq!(
        written.header("content-type").as_deref(),
        Some("application/problem+json")
    );
    assert!(
        !written.text().contains(hostile),
        "the refusal quotes neither the statement nor the literal"
    );

    let altered = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        r#"{"sql":"ALTER TABLE turmeric.events ADD COLUMN nope UInt8"}"#,
    )
    .await;
    assert_eq!(altered.status, 400, "{}", altered.text());
    assert_eq!(altered.json()["code"], "readonly");
    assert_eq!(altered.json()["type"], "urn:turmeric:sql:readonly");

    let doubled = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        r#"{"sql":"SELECT 1; SELECT 2"}"#,
    )
    .await;
    assert_eq!(doubled.status, 400, "{}", doubled.text());
    assert_eq!(doubled.json()["title"], "Bad Request");

    let without = issue(
        &world,
        a.org,
        Some(a.id),
        vec![Scope::QueryRead, Scope::EventsRead],
    )
    .await;
    let refused = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&without),
        r#"{"sql":"SELECT 1"}"#,
    )
    .await;
    assert_eq!(refused.status, 403, "raw sql needs sql:read");

    let foreign = send(
        server.addr,
        "POST",
        &sql_path(&b),
        Some(&a.token),
        r#"{"sql":"SELECT count() AS n FROM turmeric.events"}"#,
    )
    .await;
    assert_eq!(
        foreign.status, 404,
        "a pinned token cannot read another project"
    );

    // The profile's max_execution_time is 120s. sleep() cannot reach it:
    // ClickHouse caps sleep at 3s and returns code 160. This cross join runs
    // until the profile stops it with code 159.
    let timed_out = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        &format!(
            r#"{{"sql":"SELECT sum(a.number) FROM numbers(100000000) AS a, numbers(100000000) AS b WHERE '{hostile}' != ''"}}"#
        ),
    )
    .await;
    assert_eq!(timed_out.status, 422, "{}", timed_out.text());
    assert_eq!(timed_out.json()["code"], "timeout");
    assert_eq!(timed_out.json()["type"], "urn:turmeric:sql:timeout");
    assert!(
        !timed_out.text().contains(hostile),
        "the timeout problem quotes neither the statement nor the literal"
    );

    let still = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        r#"{"sql":"SELECT count() AS n FROM turmeric.events"}"#,
    )
    .await;
    assert_eq!(still.status, 200, "{}", still.text());
    assert_eq!(
        still.json()["rows"][0]["n"],
        3,
        "the refused insert wrote nothing"
    );

    // Assignment is live: a token issued before it cannot keep the earlier
    // unrestricted access. Until the restricted capability lands, the route
    // refuses rather than running the general project reader.
    let member = world
        .control
        .add_member(
            a.org,
            &format!("sql-{}", Uuid::new_v4().simple()),
            "sql@example.test",
            Role::Owner,
            &Actor::Platform,
        )
        .await
        .expect("member");
    let member_token = world
        .control
        .create_api_token(
            NewApiToken {
                org: a.org,
                actor: Actor::Member(member.id),
                scopes: Scope::ALL.to_vec(),
                project: Some(a.id),
                min_role: Role::Owner,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("member token")
        .plaintext;
    let before = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&member_token),
        r#"{"sql":"SELECT 1 AS n"}"#,
    )
    .await;
    assert_eq!(before.status, 200, "{}", before.text());
    let policy = world
        .control
        .create_access_policy(
            a.id,
            json!({
                "version": 1,
                "hidden_columns": ["events.release"],
                "hidden_keys": [],
                "data_view": []
            }),
            &Actor::Platform,
        )
        .await
        .expect("policy");
    world
        .control
        .assign_access_policy(
            a.id,
            AccessSubject::Member(member.id),
            policy.id,
            &Actor::Platform,
        )
        .await
        .expect("assign");
    let after = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&member_token),
        r#"{"sql":"SELECT 1 AS n"}"#,
    )
    .await;
    assert_eq!(after.status, 503, "{}", after.text());
    assert_eq!(after.json()["title"], "Restricted SQL unavailable");
    assert_eq!(
        after.header("content-type").as_deref(),
        Some("application/problem+json")
    );

    // `sql:read` is viewer+: a viewer token with only that scope runs SQL.
    let viewer = world
        .control
        .add_member(
            a.org,
            &format!("sql-viewer-{}", Uuid::new_v4().simple()),
            "sql-viewer@example.test",
            Role::Viewer,
            &Actor::Platform,
        )
        .await
        .expect("viewer");
    let viewer_token = world
        .control
        .create_api_token(
            NewApiToken {
                org: a.org,
                actor: Actor::Member(viewer.id),
                scopes: vec![Scope::SqlRead],
                project: Some(a.id),
                min_role: Role::Viewer,
                expires_at: None,
            },
            &Actor::Platform,
        )
        .await
        .expect("viewer token")
        .plaintext;
    let viewer_run = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&viewer_token),
        r#"{"sql":"SELECT 1 AS n"}"#,
    )
    .await;
    assert_eq!(viewer_run.status, 200, "{}", viewer_run.text());

    // The stored §8.1 property columns are part of the raw table surface
    // (185): SELECT * names them, and each is the decoded string of the
    // matching JSON key, not the raw JSON text.
    world
        .admin
        .query(&format!(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             VALUES ('{}', generateUUIDv4(), 'pageview', 'visitor', 's', now64(3), \
             '{{\"$current_url\":\"https://example.test/p\",\"$pathname\":\"/p\",\
             \"$host\":\"example.test\",\"$event_type\":\"pageview\"}}', \
             '{{}}', toDateTime('2099-01-01 00:00:00'))",
            a.ch
        ))
        .execute()
        .await
        .expect("seed a pageview");
    let all_sql = "SELECT * FROM turmeric.events WHERE event = 'pageview' LIMIT 1";
    let all_columns = json!({"sql": all_sql}).to_string();
    let stored = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        &all_columns,
    )
    .await;
    assert_eq!(stored.status, 200, "{}", stored.text());
    let stored = stored.json();
    let names: Vec<&str> = stored["columns"]
        .as_array()
        .expect("columns")
        .iter()
        .filter_map(|column| column["name"].as_str())
        .collect();
    for name in [
        "prop_current_url",
        "prop_pathname",
        "prop_host",
        "prop_event_type",
    ] {
        assert!(names.contains(&name), "{name} missing from {names:?}");
    }
    let decoded_sql = "SELECT prop_current_url AS url, prop_pathname AS path, \
        prop_host AS host, prop_event_type AS event_type, \
        JSONExtractString(properties, '$current_url') AS raw FROM turmeric.events \
        WHERE event = 'pageview' LIMIT 1";
    let decoded_query = json!({"sql": decoded_sql}).to_string();
    let decoded = send(
        server.addr,
        "POST",
        &sql_path(&a),
        Some(&a.token),
        &decoded_query,
    )
    .await;
    assert_eq!(decoded.status, 200, "{}", decoded.text());
    let row = &decoded.json()["rows"][0];
    assert_eq!(row["url"], "https://example.test/p");
    assert_eq!(row["path"], "/p");
    assert_eq!(row["host"], "example.test");
    assert_eq!(row["event_type"], "pageview");
    assert_eq!(row["url"], row["raw"]);
    server.finish().await;
}
