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
    let document = json!({"projects": projects}).to_string();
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
    let reader = readers.reader(&tenant.ch).expect("reader");
    let context = CompileContext {
        project_id: &tenant.ch,
        timezone: "UTC",
        now: Utc::now(),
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
    let cases = [
        ("not json".to_owned(), "invalid-json"),
        (wrong_version.to_string(), "unsupported-version"),
        (grouped_retention.to_string(), "unsupported-feature"),
        (missing_definition.to_string(), "unknown-definition"),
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

    let job = world
        .control
        .enqueue_query_job(NewQueryJob {
            project_id: tenant.id,
            principal: "member:crash".into(),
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
            "unused",
            json!({"matchers": [{"event": "other"}]}),
            Default::default(),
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
    let tenant = tenant(&world, ProjectSettings::default()).await;
    seed_views(&world.admin, &tenant.ch, 1).await;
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
    turmeric_store::writer::deliver(&world.admin, &settings, created_nanos, &message)
        .await
        .expect("the real writer stores and acks the batch");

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

/// The native query cache under the shipped `turmeric_ro` profile, on the CI
/// ClickHouse. The profile declares `use_query_cache` and `query_cache_tag`
/// `CHANGEABLE_IN_READONLY` and nothing else, so this proves a `readonly = 1`
/// reader can store and reuse a tagged entry, that a new connection with an
/// empty process-local map reuses it, that a different tag is a separate
/// entry, and that cross-user sharing cannot be switched on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_native_query_cache_is_reused_by_a_second_connection() {
    let Some(world) = world().await else { return };
    let tenant = tenant(&world, ProjectSettings::default()).await;
    let credentials = {
        let _guard = PROVISION.lock().await;
        turmeric_chaccess::ensure_project(&world.admin, &tenant.project)
            .await
            .expect("reader user")
    };
    let user = turmeric_chaccess::user_name(&tenant.ch).expect("reader user");
    let url = world.ch_url.clone();
    let password = credentials.password.clone();
    // A new client is a new HTTP connection, which is the empty-map process.
    let reader = || turmeric_store::client(&url, &user, &password);
    let tag = format!("probe-{}", Uuid::new_v4().simple());
    let run = |tag: String, value: u64| {
        let reader = reader();
        async move {
            let row: Count = reader
                .query("SELECT toUInt64({value:UInt64}) AS n")
                .with_setting("param_value", value.to_string())
                .with_setting("query_id", format!("probe-{}", Uuid::new_v4().simple()))
                .with_setting("use_query_cache", "1")
                .with_setting("query_cache_tag", tag)
                .fetch_one()
                .await
                .expect("the readonly reader may use the query cache");
            row.n
        }
    };
    let entries = |tag: String| {
        let admin = world.admin.clone();
        async move {
            let row: Count = admin
                .query("SELECT count() AS n FROM system.query_cache WHERE tag = {tag:String}")
                .with_setting("param_tag", tag)
                .fetch_one()
                .await
                .expect("the query cache entry");
            row.n
        }
    };

    assert_eq!(
        run(tag.clone(), 5).await,
        5,
        "the first run stores the entry"
    );
    assert_eq!(
        entries(tag.clone()).await,
        1,
        "the entry is stored under the tag"
    );
    assert_eq!(
        run(tag.clone(), 5).await,
        5,
        "the second connection reuses it"
    );
    assert_eq!(
        entries(tag.clone()).await,
        1,
        "the reuse reads the stored entry, it does not store another"
    );
    assert_eq!(
        run(format!("{tag}-other"), 7).await,
        7,
        "a different canonical key is a separate entry"
    );

    // The shipped insight statement is lease-guarded and carries the
    // attempt's deadline, so two attempts have different text under one tag.
    // One stored entry means the tag alone keys the native entry, which is
    // what the start guard and cross-process reuse both need; two means the
    // text is part of the key and the guard excludes native reuse.
    let guarded_tag = format!("guard-{}", Uuid::new_v4().simple());
    let guarded = |deadline_ms: i64, tag: String| {
        let reader = reader();
        async move {
            reader
                .query(&format!(
                    "WITH (SELECT throwIf(toUnixTimestamp64Milli(now64(3)) > {deadline_ms}, 'lease expired')) AS lease_guard \
                     SELECT * FROM (SELECT toUInt64(1) AS n) WHERE lease_guard = 0"
                ))
                .with_setting("query_id", format!("probe-{}", Uuid::new_v4().simple()))
                .with_setting("use_query_cache", "1")
                .with_setting("query_cache_tag", tag)
                .execute()
                .await
                .expect("the guarded statement runs under the reader");
        }
    };
    let deadline = Utc::now().timestamp_millis() + 600_000;
    guarded(deadline, guarded_tag.clone()).await;
    guarded(deadline + 1, guarded_tag.clone()).await;
    assert_eq!(
        entries(guarded_tag).await,
        1,
        "the tag alone keys the entry for the guarded statement"
    );

    let refused = reader()
        .query("SELECT 1")
        .with_setting("query_cache_share_between_users", "1")
        .execute()
        .await;
    assert!(
        refused.is_err(),
        "cross-user sharing is not changeable under readonly"
    );
}
