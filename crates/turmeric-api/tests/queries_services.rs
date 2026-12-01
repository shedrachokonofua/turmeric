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
use turmeric_query::{CompileContext, Insight, compile_resolved};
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

/// Issues a token of `org` pinned to `project` with exactly `scopes`.
async fn issue(world: &World, org: Uuid, project: Option<Uuid>, scopes: Vec<Scope>) -> String {
    world
        .control
        .create_api_token(
            NewApiToken {
                org,
                actor: Actor::Platform,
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
async fn seed_views(admin: &clickhouse::Client, ch: &str, rows: u64) {
    admin
        .query(&format!(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             SELECT '{ch}', generateUUIDv4(), 'view', concat('p', toString(number)), 's', \
                    toDateTime64('2026-03-29 12:00:00', 3, 'UTC'), \
                    concat('{{\"n\":', toString(number), '}}'), '{{}}', toDateTime('2099-01-01 00:00:00') \
             FROM numbers({rows})"
        ))
        .execute()
        .await
        .expect("seed events");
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
        leaf: Default::default(),
    };
    let expected = compile_resolved(reader.client(), &insight, context)
        .await
        .expect("compile")
        .execute(reader.client())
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
