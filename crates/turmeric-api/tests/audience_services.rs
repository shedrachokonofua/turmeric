//! Bot taxonomy and test-account filters against real Postgres and ClickHouse
//! (spec §10, §11).
//!
//! Seeded human, crawler and headless rows count exactly under `bots`
//! include, exclude and only, including rows stored before `$bot` existed.
//! The project settings API stores `test_account_filters`, audits the count,
//! and rejects an invalid list as `application/problem+json`. A Trends query
//! with `filter_test_accounts` excludes exactly the matching persons of the
//! authenticated project when the flag is true, and keeps them when false.
//! Each project's rules apply only to that project. A sampled query applies
//! the same rules and the bot taxonomy on the sampled leaf: factor 1 matches
//! the exact filtered count, and a smaller factor still drops the matching
//! rows instead of reading an unsampled snapshot.
//!
//! Skips unless the service URLs are set. `TURMERIC_REQUIRE_SERVICES=1` turns
//! a missing URL into a failure.

mod support;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sqlx::Connection as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use turmeric_api::ServeSettings;
use turmeric_chaccess::ReaderFactory;
use turmeric_control::{Actor, Control, NewApiToken, NewProject, ProjectSettings, Role, Scope};
use turmeric_store::definitions::Mirror;
use uuid::Uuid;

const JOB_WAIT: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(50);

struct World {
    control: Control,
    admin: clickhouse::Client,
    nats_url: String,
}

struct Tenant {
    org: Uuid,
    id: Uuid,
    ch: String,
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

/// A database of its own, so this test's API runner only claims its jobs.
async fn world() -> Option<World> {
    let pg = env("TURMERIC_DATABASE_URL")?;
    let ch_url = env("TURMERIC_CLICKHOUSE_URL")?;
    let nats_url = env("TURMERIC_NATS_URL")?;
    let name = format!("taud_{}", Uuid::new_v4().simple());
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
    let token = world
        .control
        .create_api_token(
            NewApiToken {
                org: org.id,
                actor: Actor::Platform,
                scopes: Scope::ALL.to_vec(),
                project: Some(created.id),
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
        id: created.id,
        ch: created.ch_project_id.clone(),
        token,
    }
}

async fn readers(tenants: &[&Tenant]) -> ReaderFactory {
    let ids: Vec<&str> = tenants.iter().map(|tenant| tenant.ch.as_str()).collect();
    support::readers(&ids).await.expect("reader factory")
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

/// One HTTP/1.1 request on its own connection, `Connection: close`.
async fn send(addr: SocketAddr, method: &str, path: &str, token: &str, body: &str) -> Reply {
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Authorization: Bearer {token}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    reply(addr, request).await
}

/// The same request with an unconditional `If-Match`, which the control
/// PATCH requires.
async fn send_if_match(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: &str,
) -> Reply {
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Authorization: Bearer {token}\r\nIf-Match: *\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    reply(addr, request).await
}

/// Writes one request and parses its response.
async fn reply(addr: SocketAddr, request: String) -> Reply {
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

/// One stored `page_view` for `person`, with its event and person properties
/// as JSON text. The instant falls inside the query window.
async fn insert(
    admin: &clickhouse::Client,
    project: &str,
    person: &str,
    properties: Value,
    person_properties: Value,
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
        .bind(properties.to_string())
        .bind(person_properties.to_string())
        .execute()
        .await
        .expect("seed event");
}

/// A Trends total of `page_view` over the window, with the bot mode and the
/// test-account flag as the document states them.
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

/// Submits `insight` as a job and returns its result document once it
/// succeeds.
async fn run(server: &Server, tenant: &Tenant, insight: &Value) -> Value {
    let reply = send(
        server.addr,
        "POST",
        &format!("/api/v1/projects/{}/queries", tenant.id),
        &tenant.token,
        &insight.to_string(),
    )
    .await;
    assert_eq!(reply.status, 202, "{}", reply.text());
    let id = reply.json()["id"].as_str().expect("job id").to_owned();
    let path = format!("/api/v1/projects/{}/queries/{id}", tenant.id);
    let started = Instant::now();
    loop {
        let reply = send(server.addr, "GET", &path, &tenant.token, "").await;
        let state = reply.json()["state"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        if reply.status != 200 || state == "succeeded" || state == "failed" {
            assert_eq!(reply.status, 200, "{}", reply.text());
            assert_eq!(state, "succeeded", "{}", reply.text());
            return reply.json()["result"].clone();
        }
        assert!(
            started.elapsed() < JOB_WAIT,
            "query did not settle: {}",
            reply.text()
        );
        tokio::time::sleep(POLL).await;
    }
}

/// Submits `insight` and returns the total of its single Trends series.
async fn count(server: &Server, tenant: &Tenant, insight: &Value) -> f64 {
    let result = run(server, tenant, insight).await;
    result["series"][0]["buckets"]
        .as_array()
        .expect("buckets")
        .iter()
        .map(|bucket| bucket["value"].as_f64().expect("numeric bucket"))
        .sum()
}

fn person_email(email: &str) -> Value {
    json!({
        "source": "person",
        "key": "email",
        "operator": "is",
        "values": [{"type": "string", "value": email}]
    })
}

/// The project's settings document as the API returns it.
async fn settings(server: &Server, tenant: &Tenant) -> Value {
    let reply = send(
        server.addr,
        "GET",
        &format!("/api/v1/projects/{}", tenant.id),
        &tenant.token,
        "",
    )
    .await;
    assert_eq!(reply.status, 200, "{}", reply.text());
    reply.json()["settings"].clone()
}

/// PATCHes `test_account_filters` on the project, keeping its other settings.
async fn patch_filters(server: &Server, tenant: &Tenant, filters: Value) -> Reply {
    let mut document = settings(server, tenant).await;
    document["test_account_filters"] = filters;
    send_if_match(
        server.addr,
        "PATCH",
        &format!("/api/v1/projects/{}", tenant.id),
        &tenant.token,
        &json!({"settings": document}).to_string(),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bots_and_test_accounts_filter_the_guarded_event_read() {
    let Some(world) = world().await else { return };
    let a = tenant(&world).await;
    let b = tenant(&world).await;

    // Project A: rows as ingest persists them now, plus two rows stored before
    // `$bot` existed. Humans carry person emails for the test-account rule.
    let ada = json!({"email": "ada@example.test"});
    let bea = json!({"email": "bea@example.test"});
    insert(
        &world.admin,
        &a.ch,
        "human-1",
        json!({"$bot": false, "$device_type": "desktop"}),
        ada.clone(),
    )
    .await;
    insert(
        &world.admin,
        &a.ch,
        "human-2",
        json!({"$bot": false, "$device_type": "desktop"}),
        bea,
    )
    .await;
    insert(
        &world.admin,
        &a.ch,
        "crawler",
        json!({"$bot": true, "$device_type": "bot"}),
        json!({}),
    )
    .await;
    insert(
        &world.admin,
        &a.ch,
        "headless",
        json!({"$bot": true, "$device_type": "desktop"}),
        json!({}),
    )
    .await;
    // Stored before `$bot`: only the woothee device type marks it.
    insert(
        &world.admin,
        &a.ch,
        "legacy-crawler",
        json!({"$device_type": "bot"}),
        json!({}),
    )
    .await;
    // Stored before `$bot`, as main wrote it: woothee reports headless as
    // desktop and no agent was kept, so no stored input marks it.
    insert(
        &world.admin,
        &a.ch,
        "legacy-headless",
        json!({"$device_type": "desktop"}),
        json!({}),
    )
    .await;
    // Stored before `$bot`, with a client-supplied flag ingest did not
    // overwrite. It cannot be told apart from a server verdict, so it counts.
    insert(
        &world.admin,
        &a.ch,
        "forged-bot",
        json!({"$bot": true}),
        json!({}),
    )
    .await;

    // Project B: the same shapes, every person carrying ada's email except
    // `extra-human`, which carries eve's. Any rule of A's that leaked would
    // drop B's ada rows; any rule of B's that leaked would drop eve's.
    let eve = json!({"email": "eve@example.test"});
    for (person, properties) in [
        ("human-1", json!({"$bot": false})),
        ("crawler", json!({"$bot": true, "$device_type": "bot"})),
        ("headless", json!({"$bot": true, "$device_type": "desktop"})),
        ("legacy-crawler", json!({"$device_type": "bot"})),
        ("legacy-headless", json!({"$device_type": "desktop"})),
    ] {
        insert(&world.admin, &b.ch, person, properties, ada.clone()).await;
    }
    insert(
        &world.admin,
        &b.ch,
        "extra-human",
        json!({"$bot": false}),
        eve.clone(),
    )
    .await;

    let readers = readers(&[&a, &b]).await;
    let server = start(&world, readers).await;

    // Bot modes: include keeps all seven; exclude keeps the three humans; only
    // keeps the four automated rows, including the signature-matched headless
    // row ingest stores with a desktop device type. The pre-`$bot` headless row
    // has no remaining evidence and stays human; a pre-change client `$bot`
    // cannot be told apart from a server verdict, so it counts.
    assert_eq!(count(&server, &a, &trends(None, false)).await, 7.0);
    assert_eq!(
        count(&server, &a, &trends(Some("include"), false)).await,
        7.0
    );
    assert_eq!(
        count(&server, &a, &trends(Some("exclude"), false)).await,
        3.0
    );
    assert_eq!(count(&server, &a, &trends(Some("only"), false)).await, 4.0);
    assert_eq!(
        count(&server, &b, &trends(Some("exclude"), false)).await,
        3.0
    );

    // A fresh project's list is empty, so the flag excludes nobody.
    assert_eq!(
        settings(&server, &a).await["test_account_filters"],
        json!([])
    );
    assert_eq!(count(&server, &b, &trends(None, true)).await, 6.0);

    // An invalid rule is refused: 400 problem+json, nothing stored.
    let invalid = json!([{
        "source": "event",
        "key": "",
        "operator": "is",
        "values": [{"type": "string", "value": "qa"}]
    }]);
    let rejected = patch_filters(&server, &a, invalid).await;
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert_eq!(
        rejected.header("content-type").as_deref(),
        Some("application/problem+json"),
        "{}",
        rejected.text()
    );
    assert!(
        rejected.json()["detail"]
            .as_str()
            .unwrap_or_default()
            .contains("test_account_filters"),
        "{}",
        rejected.text()
    );
    assert_eq!(
        settings(&server, &a).await["test_account_filters"],
        json!([])
    );

    // A date-time value that cannot parse is refused too: compilation would
    // otherwise reject every later opted-in query on the project.
    let malformed = json!([{
        "source": "event",
        "key": "created",
        "operator": "gte",
        "values": [{"type": "date_time", "value": "not-a-date"}]
    }]);
    let rejected = patch_filters(&server, &a, malformed).await;
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert_eq!(
        rejected.header("content-type").as_deref(),
        Some("application/problem+json"),
        "{}",
        rejected.text()
    );
    assert_eq!(
        settings(&server, &a).await["test_account_filters"],
        json!([])
    );

    // `null` names the key but is not a list, so it is invalid rather than an
    // omission. An uncompilable regex would fail every later opted-in query,
    // so each pattern is probed with the ClickHouse `match` engine the rule
    // runs on. Rust's engine accepts stacked repetitions and `(?x)`, which
    // that engine rejects, so these must be refused and stored nowhere.
    for filters in [
        json!(null),
        json!([{
            "source": "event",
            "key": "path",
            "operator": "regex",
            "values": [{"type": "string", "value": "["}]
        }]),
        json!([{
            "source": "event",
            "key": "path",
            "operator": "regex",
            "values": [{"type": "string", "value": "(?x)^qa$"}]
        }]),
        json!([{
            "source": "event",
            "key": "path",
            "operator": "regex",
            "values": [{"type": "string", "value": "a{1001}"}]
        }]),
        json!([{
            "source": "event",
            "key": "path",
            "operator": "regex",
            "values": [{"type": "string", "value": "a**"}]
        }]),
        json!([{
            "source": "event",
            "key": "path",
            "operator": "regex",
            "values": [{"type": "string", "value": "a{2}{3}"}]
        }]),
        json!([{
            "source": "event",
            "key": "path",
            "operator": "regex",
            "values": [{"type": "string", "value": "(a{100}){11}"}]
        }]),
        // The rule and value caps run before any engine probe, so an oversized
        // list is refused without a query.
        json!(
            (0..9)
                .map(|index| json!({
                    "source": "event",
                    "key": format!("k{index}"),
                    "operator": "is",
                    "values": [{"type": "string", "value": "x"}]
                }))
                .collect::<Vec<_>>()
        ),
        json!([{
            "source": "event",
            "key": "path",
            "operator": "regex",
            "values": (0..17)
                .map(|_| json!({"type": "string", "value": "^qa$"}))
                .collect::<Vec<_>>()
        }]),
    ] {
        let rejected = patch_filters(&server, &a, filters).await;
        assert_eq!(rejected.status, 400, "{}", rejected.text());
        assert_eq!(
            rejected.header("content-type").as_deref(),
            Some("application/problem+json"),
            "{}",
            rejected.text()
        );
        assert_eq!(
            settings(&server, &a).await["test_account_filters"],
            json!([])
        );
    }

    // The engine accepts an ordinary pattern, and the settings API stores it.
    let accepted = json!([{
        "source": "event",
        "key": "path",
        "operator": "regex",
        "values": [{"type": "string", "value": "^/qa(/|$)"}]
    }]);
    let stored = patch_filters(&server, &a, accepted.clone()).await;
    assert_eq!(stored.status, 200, "{}", stored.text());
    assert_eq!(
        settings(&server, &a).await["test_account_filters"],
        accepted
    );
    let cleared = patch_filters(&server, &a, json!([])).await;
    assert_eq!(cleared.status, 200, "{}", cleared.text());

    // A misspelled settings key is a 400, not a silent default that would
    // replace a stored quota with unlimited.
    let mut document = settings(&server, &a).await;
    document["max_event_per_day"] = json!(1);
    let rejected = send(
        server.addr,
        "PATCH",
        &format!("/api/v1/projects/{}", a.id),
        &a.token,
        &json!({"settings": document}).to_string(),
    )
    .await;
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert_eq!(
        rejected.header("content-type").as_deref(),
        Some("application/problem+json"),
        "{}",
        rejected.text()
    );

    // A valid rule on A is stored and audited with its count.
    let rule = json!([person_email("ada@example.test")]);
    let stored = patch_filters(&server, &a, rule.clone()).await;
    assert_eq!(stored.status, 200, "{}", stored.text());
    assert_eq!(settings(&server, &a).await["test_account_filters"], rule);

    let audit = send(
        server.addr,
        "GET",
        &format!("/api/v1/orgs/{}/audit?project={}", a.org, a.id),
        &a.token,
        "",
    )
    .await;
    assert_eq!(audit.status, 200, "{}", audit.text());
    let audited = audit
        .json()
        .as_array()
        .expect("audit rows")
        .iter()
        .any(|row| {
            row["action"] == "project.update" && row["details"]["test_account_filters"] == 1
        });
    assert!(
        audited,
        "the stored filter count is audited: {}",
        audit.text()
    );

    // The flag drops only A's ada person; the document cannot supply rules.
    assert_eq!(count(&server, &a, &trends(None, false)).await, 7.0);
    assert_eq!(count(&server, &a, &trends(None, true)).await, 6.0);

    // B's settings are its own: its rule drops only eve, and A's ada rule
    // does not reach B's ada rows. A keeps its count after B changes.
    let eve_rule = json!([person_email("eve@example.test")]);
    let b_stored = patch_filters(&server, &b, eve_rule).await;
    assert_eq!(b_stored.status, 200, "{}", b_stored.text());
    assert_eq!(count(&server, &b, &trends(None, true)).await, 5.0);
    assert_eq!(count(&server, &b, &trends(None, false)).await, 6.0);
    assert_eq!(count(&server, &a, &trends(None, true)).await, 6.0);

    server.finish().await;
}

/// The stored rule `lower(event.team)`, as the definitions API takes it.
fn team_lower_rule() -> Value {
    let key = json!({"source": "event", "key": "team"});
    let team = json!({"op": "property", "property": key, "value_type": "string"});
    json!({"expression": {"op": "lower", "value": team}})
}

/// A test-account rule on `key`: the value is `core`, as an event filter.
fn team_rule(key: &str) -> Value {
    json!([{
        "source": "event",
        "key": key,
        "operator": "is",
        "values": [{"type": "string", "value": "core"}]
    }])
}

/// A test-account rule over a derived property reads the project's stored
/// definition. A rule that cannot be applied is refused when it is saved or
/// submitted, never run and failed inside ClickHouse.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_account_rules_resolve_derived_definitions() {
    let Some(world) = world().await else { return };
    let c = tenant(&world).await;
    insert(
        &world.admin,
        &c.ch,
        "core-1",
        json!({"team": "Core"}),
        json!({}),
    )
    .await;
    insert(
        &world.admin,
        &c.ch,
        "core-2",
        json!({"team": "core"}),
        json!({}),
    )
    .await;
    insert(
        &world.admin,
        &c.ch,
        "sales",
        json!({"team": "Sales"}),
        json!({}),
    )
    .await;
    insert(&world.admin, &c.ch, "unset", json!({}), json!({})).await;

    let readers = readers(&[&c]).await;
    let server = start(&world, readers).await;

    // The definitions API stores the rule. The mirror sync makes it readable to
    // the query path, as the turmeric binary's definition sync does.
    let stored = send(
        server.addr,
        "PUT",
        &format!(
            "/api/v1/projects/{}/definitions/property-rules/team_lower",
            c.id
        ),
        &c.token,
        &json!({"definition": team_lower_rule(), "rows": {}}).to_string(),
    )
    .await;
    assert_eq!(stored.status, 201, "{}", stored.text());
    let mut mirror = Mirror::default();
    mirror
        .poll(&world.control, &world.admin)
        .await
        .expect("mirror sync");

    // The rule drops the two core rows only when the insight applies it.
    let applied = patch_filters(&server, &c, team_rule("derived:team_lower")).await;
    assert_eq!(applied.status, 200, "{}", applied.text());
    assert_eq!(count(&server, &c, &trends(None, false)).await, 4.0);
    assert_eq!(count(&server, &c, &trends(None, true)).await, 2.0);

    // A rule naming no definition is refused at submit with a problem.
    let missing = patch_filters(&server, &c, team_rule("derived:team_missing")).await;
    assert_eq!(missing.status, 200, "{}", missing.text());
    let refused = send(
        server.addr,
        "POST",
        &format!("/api/v1/projects/{}/queries", c.id),
        &c.token,
        &trends(None, true).to_string(),
    )
    .await;
    assert_eq!(refused.status, 400, "{}", refused.text());
    assert_eq!(
        refused.header("content-type").as_deref(),
        Some("application/problem+json"),
        "{}",
        refused.text()
    );
    // Unflagged, the missing name is never read, so the query still runs.
    assert_eq!(count(&server, &c, &trends(None, false)).await, 4.0);

    // Person and group rules are refused when saved; nothing is stored.
    let person = json!([{
        "source": "person",
        "key": "derived:team_lower",
        "operator": "is",
        "values": [{"type": "string", "value": "core"}]
    }]);
    let rejected = patch_filters(&server, &c, person).await;
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert_eq!(
        rejected.header("content-type").as_deref(),
        Some("application/problem+json"),
        "{}",
        rejected.text()
    );
    let group = json!([{
        "source": "group",
        "group_type": "company",
        "key": "name",
        "operator": "is",
        "values": [{"type": "string", "value": "acme"}]
    }]);
    let rejected = patch_filters(&server, &c, group).await;
    assert_eq!(rejected.status, 400, "{}", rejected.text());
    assert_eq!(
        settings(&server, &c).await["test_account_filters"],
        team_rule("derived:team_missing")
    );

    server.finish().await;
}

/// `insight` with an explicit sampling factor. Factor 1 is exact.
fn sampled(insight: &Value, factor: f64) -> Value {
    let mut document = insight.clone();
    document["sampling"] = json!({"factor": factor});
    document
}

/// The actors a factor of 0.5 keeps, hashed the way the compiler hashes an
/// actor in `project`.
async fn kept_actors(admin: &clickhouse::Client, project: &str, actors: &[&str]) -> Vec<String> {
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct Actor {
        actor: String,
    }
    let listed = actors
        .iter()
        .map(|actor| format!("('{project}', '{actor}')"))
        .collect::<Vec<_>>()
        .join(", ");
    admin
        .query(&format!(
            "SELECT actor FROM (SELECT arrayJoin([{listed}]) AS pair, tupleElement(pair, 2) AS actor) \
             WHERE cityHash64(tupleElement(pair, 1), actor) % 1000000 < 500000"
        ))
        .fetch_all::<Actor>()
        .await
        .expect("kept actors")
        .into_iter()
        .map(|row| row.actor)
        .collect()
}

/// The sixteen seeded humans a factor of 0.5 keeps.
async fn kept_people(admin: &clickhouse::Client, project: &str) -> Vec<String> {
    let humans: Vec<String> = (0..16).map(|index| format!("human-{index:02}")).collect();
    let listed: Vec<&str> = humans.iter().map(String::as_str).collect();
    kept_actors(admin, project, &listed).await
}

/// One event an hour after the rows `insert` writes, so its person properties
/// are that person's latest snapshot.
async fn insert_later(
    admin: &clickhouse::Client,
    project: &str,
    person: &str,
    properties: Value,
    person_properties: Value,
) {
    admin
        .query(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             SELECT ?, generateUUIDv4(), 'page_view', ?, ?, \
                    toDateTime64('2026-03-29 13:00:00', 3, 'UTC'), ?, ?, \
                    toDateTime('2099-01-01 00:00:00')",
        )
        .bind(project)
        .bind(person)
        .bind(format!("s-{person}-later"))
        .bind(properties.to_string())
        .bind(person_properties.to_string())
        .execute()
        .await
        .expect("seed later event");
}

/// A derived test-account rule and the bot taxonomy apply on the sampled leaf.
/// Factor 1 equals the exact filtered count and carries no estimate. A person
/// rule reads the latest snapshot: an older non-matching profile does not keep
/// a person whose latest profile matches. A real factor reports the actor
/// estimate and its executed count stays inside the filtered population.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sampled_audience_filters_match_the_exact_query_at_factor_one() {
    let Some(world) = world().await else { return };
    let project = tenant(&world).await;
    for (person, properties, person_properties) in [
        ("core-1", json!({"team": "Core"}), json!({})),
        ("core-2", json!({"team": "core"}), json!({})),
        (
            "crawler",
            json!({"$bot": true, "$device_type": "bot"}),
            json!({}),
        ),
        ("ada", json!({}), json!({"email": "earlier@example.test"})),
    ] {
        insert(
            &world.admin,
            &project.ch,
            person,
            properties,
            person_properties,
        )
        .await;
    }
    for index in 0..16 {
        insert(
            &world.admin,
            &project.ch,
            &format!("human-{index:02}"),
            json!({"team": "Design"}),
            json!({}),
        )
        .await;
    }
    insert_later(
        &world.admin,
        &project.ch,
        "ada",
        json!({}),
        json!({"email": "ada@example.test"}),
    )
    .await;

    let factory = readers(&[&project]).await;
    let server = start(&world, factory).await;
    let stored = send(
        server.addr,
        "PUT",
        &format!(
            "/api/v1/projects/{}/definitions/property-rules/team_lower",
            project.id
        ),
        &project.token,
        &json!({"definition": team_lower_rule(), "rows": {}}).to_string(),
    )
    .await;
    assert_eq!(stored.status, 201, "{}", stored.text());
    let mut mirror = Mirror::default();
    mirror
        .poll(&world.control, &world.admin)
        .await
        .expect("mirror sync");
    let mut rules = team_rule("derived:team_lower");
    rules
        .as_array_mut()
        .expect("rules")
        .push(person_email("ada@example.test"));
    let applied = patch_filters(&server, &project, rules).await;
    assert_eq!(applied.status, 200, "{}", applied.text());

    let filtered = trends(Some("exclude"), true);
    // Twenty-one rows. Both core rows, the crawler and both of ada's rows
    // drop, leaving the sixteen humans.
    let exact = count(&server, &project, &filtered).await;
    assert_eq!(exact, 16.0);
    // Without the flag only the crawler drops.
    assert_eq!(
        count(&server, &project, &trends(Some("exclude"), false)).await,
        20.0
    );
    let one = send(
        server.addr,
        "POST",
        &format!("/api/v1/projects/{}/queries", project.id),
        &project.token,
        &sampled(&filtered, 1.0).to_string(),
    )
    .await;
    assert_eq!(one.status, 202, "{}", one.text());
    let one_id = one.json()["id"].as_str().expect("job id").to_owned();
    let one_path = format!("/api/v1/projects/{}/queries/{one_id}", project.id);
    let started = Instant::now();
    let one_body = loop {
        let reply = send(server.addr, "GET", &one_path, &project.token, "").await;
        let state = reply.json()["state"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        if reply.status != 200 || state == "succeeded" || state == "failed" {
            assert_eq!(state, "succeeded", "{}", reply.text());
            break reply.json();
        }
        assert!(started.elapsed() < JOB_WAIT, "query did not settle");
        tokio::time::sleep(POLL).await;
    };
    let one_total: f64 = one_body["result"]["series"][0]["buckets"]
        .as_array()
        .expect("buckets")
        .iter()
        .map(|bucket| bucket["value"].as_f64().expect("numeric bucket"))
        .sum();
    assert_eq!(one_total, exact, "factor 1 equals the exact filtered count");
    assert!(
        one_body["result"]["sampling"].is_null(),
        "factor 1 carries no estimate: {}",
        one_body
    );

    // A real factor reports the actor estimate. The kept actors are read back
    // with the same hash the compiler uses, and each one's extrapolated count
    // is one event: a kept core, crawler or ada row would put someone else in
    // the result.
    let reader = readers(&[&project])
        .await
        .project_capability(&project.ch)
        .expect("reader")
        .client()
        .clone();
    let insight = turmeric_query::parse(sampled(&filtered, 0.5).to_string().as_bytes())
        .expect("sampled insight");
    let stored_rules = world
        .control
        .settings(project.id)
        .await
        .expect("settings")
        .test_account_filters;
    let context = turmeric_query::CompileContext {
        project_id: &project.ch,
        timezone: "UTC",
        now: chrono::Utc::now(),
        test_account_filters: &stored_rules,
    };
    let cap = turmeric_query::ProjectReadCapability::new(reader, project.ch.clone());
    let compiled = turmeric_query::compile_resolved(&cap, &insight, context)
        .await
        .expect("compile");
    let result = compiled.execute(&cap).await.expect("execute");
    let turmeric_query::QueryResult::Trends(trends) = result else {
        panic!("trends");
    };
    let estimate = trends
        .sampling
        .as_ref()
        .expect("a real factor reports an estimate");
    assert_eq!(estimate.method, "actor");
    assert_eq!(estimate.requested_factor, 0.5);
    let kept = kept_people(&world.admin, &project.ch).await;
    assert!(
        !kept.is_empty(),
        "factor 0.5 kept nobody out of sixteen humans"
    );
    let scale = 1_000_000.0 / estimate.kept_slots as f64;
    let sampled_total: f64 = trends.series[0]
        .buckets
        .iter()
        .map(|bucket| {
            bucket
                .value
                .as_ref()
                .and_then(|value| value.as_f64())
                .unwrap_or(0.0)
        })
        .sum();
    let expected = kept.len() as f64 * scale;
    assert!(
        (sampled_total - expected).abs() < 1e-6,
        "sample {sampled_total} is not the {kept:?} humans scaled by {scale}"
    );

    server.finish().await;
}

/// One `$pageview` seed for a Paths session. `$pathname` is set from `path`.
struct PathSeed {
    person: String,
    session: String,
    path: &'static str,
    offset: u64,
    properties: Value,
    person_properties: Value,
}

/// A step `offset` seconds past the seeded instant.
async fn insert_step(admin: &clickhouse::Client, project: &str, seed: PathSeed) {
    let mut properties = seed.properties;
    properties["$pathname"] = json!(seed.path);
    admin
        .query(&format!(
            "INSERT INTO turmeric.events \
             (project_id, uuid, event, distinct_id, session_id, ts, properties, person_properties, expire_at) \
             SELECT ?, generateUUIDv4(), '$pageview', ?, ?, \
                    toDateTime64('2026-03-29 12:00:00', 3, 'UTC') + toIntervalSecond({}), ?, ?, \
                    toDateTime('2099-01-01 00:00:00')",
            seed.offset
        ))
        .bind(project)
        .bind(seed.person.as_str())
        .bind(seed.session.as_str())
        .bind(properties.to_string())
        .bind(seed.person_properties.to_string())
        .execute()
        .await
        .expect("seed path step");
}

/// A forward Paths insight anchored at `/`, one step ahead.
fn paths_insight(bots: Option<&str>, filter_test_accounts: bool) -> Value {
    let mut document = json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-03-28T00:00:00Z", "until": "2026-03-31T00:00:00Z"},
        "interval": "day",
        "insight": {"kind": "paths", "direction": "forward", "start": {"source": "url", "path": "/"}, "max_steps": 1}
    });
    if let Some(bots) = bots {
        document["bots"] = json!(bots);
    }
    if filter_test_accounts {
        document["filter_test_accounts"] = json!(true);
    }
    document
}

/// Sessions that reached position zero of a Paths result.
async fn path_sessions(server: &Server, tenant: &Tenant, insight: &Value) -> f64 {
    run(server, tenant, insight).await["nodes"]
        .as_array()
        .expect("nodes")
        .iter()
        .filter(|node| node["index"] == 0)
        .map(|node| node["sessions"].as_f64().expect("sessions"))
        .sum()
}

/// Bot handling and test-account exclusion guard a Paths session read. Exact
/// counts cover include, exclude and only; a person rule and a derived event
/// rule each drop their own sessions; a project's rules stay its own. A
/// sampled path applies the same audience after the session-completeness
/// window: factor 1 equals the exact filtered count, and a smaller factor
/// drops a session any dropped actor touches instead of inventing an edge.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paths_audience_filters_session_reads() {
    let Some(world) = world().await else { return };
    let a = tenant(&world).await;
    let b = tenant(&world).await;

    // A: sixteen human sessions, one crawler, one headless, one qa session a
    // person rule drops, and one mixed session the crawler anchors and a
    // human continues. `human-07` is a test account through the derived
    // `team` rule; qa through its person email.
    for index in 0..16 {
        let person = format!("human-{index:02}");
        let team = if index == 7 { "Core" } else { "Design" };
        for (path, offset) in [("/", 0), ("/next", 1)] {
            insert_step(
                &world.admin,
                &a.ch,
                PathSeed {
                    person: person.clone(),
                    session: format!("s-{person}"),
                    path,
                    offset,
                    properties: json!({"team": team}),
                    person_properties: json!({"email": format!("{person}@example.test")}),
                },
            )
            .await;
        }
    }
    for (person, automated) in [
        ("crawler", json!({"$bot": true, "$device_type": "bot"})),
        ("headless", json!({"$bot": true, "$device_type": "desktop"})),
    ] {
        for (path, offset) in [("/", 0), ("/next", 1)] {
            insert_step(
                &world.admin,
                &a.ch,
                PathSeed {
                    person: person.into(),
                    session: format!("s-{person}"),
                    path,
                    offset,
                    properties: automated.clone(),
                    person_properties: json!({}),
                },
            )
            .await;
        }
    }
    for (path, offset) in [("/", 0), ("/next", 1)] {
        insert_step(
            &world.admin,
            &a.ch,
            PathSeed {
                person: "qa".into(),
                session: "s-qa".into(),
                path,
                offset,
                properties: json!({"team": "Design"}),
                person_properties: json!({"email": "qa@example.test"}),
            },
        )
        .await;
    }
    // The mixed session: the crawler anchors it and the human continues it,
    // so each bot mode keeps a step of the other actor.
    for (person, path, offset, properties) in [
        (
            "crawler",
            "/",
            2,
            json!({"$bot": true, "$device_type": "bot"}),
        ),
        ("human-00", "/", 3, json!({"team": "Design"})),
        ("human-00", "/next", 4, json!({"team": "Design"})),
    ] {
        insert_step(
            &world.admin,
            &a.ch,
            PathSeed {
                person: person.into(),
                session: "s-mixed".into(),
                path,
                offset,
                properties,
                person_properties: if person == "crawler" {
                    json!({})
                } else {
                    json!({"email": "human-00@example.test"})
                },
            },
        )
        .await;
    }

    // B: two sessions. The first carries A's rule email, the second B's own;
    // A's rule must never reach B.
    for (person, email) in [
        ("human-07", "qa@example.test"),
        ("b-qa", "bqa@example.test"),
    ] {
        for (path, offset) in [("/", 0), ("/next", 1)] {
            insert_step(
                &world.admin,
                &b.ch,
                PathSeed {
                    person: person.into(),
                    session: format!("s-b-{person}"),
                    path,
                    offset,
                    properties: json!({"team": "Core"}),
                    person_properties: json!({"email": email}),
                },
            )
            .await;
        }
    }

    let factory = readers(&[&a, &b]).await;
    let server = start(&world, factory).await;

    // All twenty sessions; exclude keeps the sixteen humans, qa and the
    // mixed session; only keeps the two automated sessions and the mixed one.
    assert_eq!(
        path_sessions(&server, &a, &paths_insight(None, false)).await,
        20.0
    );
    assert_eq!(
        path_sessions(&server, &a, &paths_insight(Some("include"), false)).await,
        20.0
    );
    assert_eq!(
        path_sessions(&server, &a, &paths_insight(Some("exclude"), false)).await,
        18.0
    );
    assert_eq!(
        path_sessions(&server, &a, &paths_insight(Some("only"), false)).await,
        3.0
    );

    // The derived `team` rule and the person `email` rule are stored on A.
    let stored = send(
        server.addr,
        "PUT",
        &format!(
            "/api/v1/projects/{}/definitions/property-rules/team_lower",
            a.id
        ),
        &a.token,
        &json!({"definition": team_lower_rule(), "rows": {}}).to_string(),
    )
    .await;
    assert_eq!(stored.status, 201, "{}", stored.text());
    let mut mirror = Mirror::default();
    mirror
        .poll(&world.control, &world.admin)
        .await
        .expect("mirror sync");
    let mut rules = team_rule("derived:team_lower");
    rules
        .as_array_mut()
        .expect("rules")
        .push(person_email("qa@example.test"));
    let applied = patch_filters(&server, &a, rules).await;
    assert_eq!(applied.status, 200, "{}", applied.text());

    // Off, the rules never run. On, the derived rule drops `human-07` and
    // the person rule drops qa's session.
    assert_eq!(
        path_sessions(&server, &a, &paths_insight(None, false)).await,
        20.0
    );
    assert_eq!(
        path_sessions(&server, &a, &paths_insight(None, true)).await,
        18.0
    );
    // A person-only list drops qa alone.
    let applied = patch_filters(&server, &a, json!([person_email("qa@example.test")])).await;
    assert_eq!(applied.status, 200, "{}", applied.text());
    assert_eq!(
        path_sessions(&server, &a, &paths_insight(None, true)).await,
        19.0
    );
    let mut rules = team_rule("derived:team_lower");
    rules
        .as_array_mut()
        .expect("rules")
        .push(person_email("qa@example.test"));
    let applied = patch_filters(&server, &a, rules).await;
    assert_eq!(applied.status, 200, "{}", applied.text());

    // Project isolation: B has no rules, so B's flag excludes nobody even
    // though B carries A's rule email. B's own rule drops only its `b-qa`
    // session, and A keeps its count.
    assert_eq!(
        path_sessions(&server, &b, &paths_insight(None, true)).await,
        2.0
    );
    let applied = patch_filters(&server, &b, json!([person_email("bqa@example.test")])).await;
    assert_eq!(applied.status, 200, "{}", applied.text());
    assert_eq!(
        path_sessions(&server, &b, &paths_insight(None, true)).await,
        1.0
    );
    let filtered = paths_insight(Some("exclude"), true);
    assert_eq!(path_sessions(&server, &a, &filtered).await, 16.0);

    // Factor 1 is the exact filtered read and reports no estimate.
    let one = run(&server, &a, &sampled(&filtered, 1.0)).await;
    let one_sessions: f64 = one["nodes"]
        .as_array()
        .expect("nodes")
        .iter()
        .filter(|node| node["index"] == 0)
        .map(|node| node["sessions"].as_f64().expect("sessions"))
        .sum();
    assert_eq!(
        one_sessions, 16.0,
        "factor 1 equals the exact filtered count"
    );
    assert!(
        one["sampling"].is_null(),
        "factor 1 carries no estimate: {one}"
    );

    // A real factor keeps or drops whole actors. A session counts only when
    // the sample kept every actor in it and a filtered step remains: the
    // mixed session needs both human-00 and the crawler, and the crawler's
    // own session has no step left after the bot filter.
    let actors: Vec<String> = (0..16)
        .map(|index| format!("human-{index:02}"))
        .chain(["crawler".to_owned()])
        .collect();
    let listed: Vec<&str> = actors.iter().map(String::as_str).collect();
    let kept = kept_actors(&world.admin, &a.ch, &listed).await;
    assert!(!kept.is_empty(), "factor 0.5 kept nobody out of seventeen");
    let kept_human = |person: &str| kept.iter().any(|actor| actor.as_str() == person);
    let mut expected = 0.0;
    for index in 0..16 {
        let person = format!("human-{index:02}");
        if person != "human-07" && kept_human(&person) {
            expected += 1.0;
        }
    }
    if kept_human("human-00") && kept_human("crawler") {
        expected += 1.0;
    }
    let half = run(&server, &a, &sampled(&filtered, 0.5)).await;
    let half_sessions: f64 = half["nodes"]
        .as_array()
        .expect("nodes")
        .iter()
        .filter(|node| node["index"] == 0)
        .map(|node| node["sessions"].as_f64().expect("sessions"))
        .sum();
    assert_eq!(
        half_sessions, expected,
        "the sample kept {kept:?}; expected {expected} complete filtered sessions"
    );
    assert_eq!(half["sampling"]["method"], "actor");
    assert_eq!(half["sampling"]["requested_factor"], json!(0.5));

    server.finish().await;
}

/// A test-account rule's allowlisted key reads the column its source names.
/// In person position `$host` reads the person snapshot, never the event's
/// stored `prop_host`; in event position it reads the event.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_account_person_and_event_host_rules_do_not_alias() {
    let Some(world) = world().await else { return };
    let project = tenant(&world).await;
    insert(
        &world.admin,
        &project.ch,
        "one",
        json!({"$host": "event.test"}),
        json!({"$host": "person.test"}),
    )
    .await;
    insert(
        &world.admin,
        &project.ch,
        "two",
        json!({"$host": "event.test"}),
        json!({"$host": "other.test"}),
    )
    .await;
    let factory = readers(&[&project]).await;
    let server = start(&world, factory).await;

    let host = |source: &str, value: &str| {
        json!([{
            "source": source,
            "key": "$host",
            "operator": "is",
            "values": [{"type": "string", "value": value}]
        }])
    };

    // The event rule reads the event's `$host` and drops both rows.
    let applied = patch_filters(&server, &project, host("event", "event.test")).await;
    assert_eq!(applied.status, 200, "{}", applied.text());
    assert_eq!(count(&server, &project, &trends(None, false)).await, 2.0);
    assert_eq!(count(&server, &project, &trends(None, true)).await, 0.0);

    // The person snapshot carries `person.test`, not the event's value. A
    // person rule that read the stored event column would drop both rows.
    let applied = patch_filters(&server, &project, host("person", "event.test")).await;
    assert_eq!(applied.status, 200, "{}", applied.text());
    assert_eq!(count(&server, &project, &trends(None, true)).await, 2.0);

    let applied = patch_filters(&server, &project, host("person", "person.test")).await;
    assert_eq!(applied.status, 200, "{}", applied.text());
    assert_eq!(count(&server, &project, &trends(None, true)).await, 1.0);

    server.finish().await;
}
