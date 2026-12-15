//! Restricted native read surfaces (M5 access policies, spec §10 §11): the
//! effective restriction is enforced by ClickHouse itself, not by a caller.
//!
//! One sequential test owns the suite because it performs destructive,
//! serialized fixture work: it seeds `turmeric.events`, adds and drops a
//! materialized alias on that shared table, temporarily shrinks this project's
//! quota, and provisions/deprovisions restricted users and policies. All grant
//! transitions run on this serialized fixture, never concurrently against
//! shared grants (cargo runs test binaries one at a time; tests within this
//! binary are one).
//!
//! Skips unless `TURMERIC_CLICKHOUSE_URL` and `TURMERIC_DATABASE_URL` are set;
//! `TURMERIC_REQUIRE_SERVICES=1` turns a missing service into a failure.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};
use clickhouse::Client;
use serde::{Deserialize, Serialize};
use turmeric_chaccess::{
    Credentials, Limits, RESTRICTED_SCHEMA_REVISION, RestrictedDescriptor, deprovision_restricted,
    ensure_project, ensure_restricted, ensure_restricted_with_limits,
    release_test_materializations, restricted_descriptor, restricted_surface_name,
};
use turmeric_control::Project;
use turmeric_protocol::replay_index::{IngestedReplayIndex, ReplayChunk};
use turmeric_query::{
    AccessSubject, Authority, ColumnSelector, EffectiveAccess, EffectiveScope, FilterOperator,
    FilterSource, FilterValue, KeySelector, PropertyFilter, Restrictions,
};
use uuid::Uuid;

mod support;

/// The tests in this binary provision users, policies and grants on the shared
/// ClickHouse instance, so they run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

const DAYS: u32 = 365;

fn clickhouse_url() -> Option<String> {
    match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => Some(url),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("TURMERIC_CLICKHOUSE_URL must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: TURMERIC_CLICKHOUSE_URL not set");
            None
        }
    }
}

fn project(ch_project_id: &str) -> Project {
    Project {
        id: Uuid::new_v4(),
        org_id: Uuid::new_v4(),
        slug: ch_project_id.to_owned(),
        name: ch_project_id.to_owned(),
        ch_project_id: ch_project_id.to_owned(),
        version: 1,
        managed_by: None,
        created_at: Utc::now(),
    }
}

fn instant(offset_seconds: i64) -> DateTime<Utc> {
    "2026-10-20T12:00:00.000Z"
        .parse::<DateTime<Utc>>()
        .expect("timestamp")
        + TimeDelta::seconds(offset_seconds)
}

/// One fixture event, written the same way the store writes events (named
/// JSON columns), plus the person snapshot the SDK snapshot would carry.
#[derive(Serialize, clickhouse::Row)]
struct FixtureEvent {
    project_id: String,
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
    event: String,
    distinct_id: String,
    session_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    ts: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    client_ts: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    sent_at: DateTime<Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: DateTime<Utc>,
    properties: String,
    groups: BTreeMap<String, String>,
    person_properties: String,
    release: String,
    trace_id: String,
    span_id: String,
    batch_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: DateTime<Utc>,
}

struct Event<'a> {
    distinct_id: &'a str,
    session_id: &'a str,
    offset: i64,
    properties: serde_json::Value,
    person_properties: serde_json::Value,
    release: &'a str,
}

async fn insert_events(admin: &Client, project_id: &str, events: &[Event<'_>]) {
    let mut insert = admin
        .insert_unescaped::<FixtureEvent>("turmeric.events")
        .await
        .expect("events insert");
    for event in events {
        let ts = instant(event.offset);
        insert
            .write(&FixtureEvent {
                project_id: project_id.to_owned(),
                uuid: Uuid::new_v4(),
                event: "$pageview".into(),
                distinct_id: event.distinct_id.to_owned(),
                session_id: event.session_id.to_owned(),
                ts,
                client_ts: ts,
                sent_at: ts,
                received_at: ts,
                properties: serde_json::to_string(&event.properties).expect("properties"),
                groups: BTreeMap::new(),
                person_properties: serde_json::to_string(&event.person_properties)
                    .expect("person properties"),
                release: event.release.to_owned(),
                trace_id: String::new(),
                span_id: String::new(),
                batch_id: format!("batch-{}", Uuid::new_v4().simple()),
                expire_at: ts + TimeDelta::days(i64::from(DAYS)),
            })
            .await
            .expect("write fixture event");
    }
    insert.end().await.expect("insert fixture events");
}

#[derive(clickhouse::Row, Deserialize)]
struct ColumnName {
    name: String,
}

/// The suite provisions and drops surfaces repeatedly. Reset leftovers from an
/// earlier run first: they count against hard caps and their materialized
/// expressions would pollute the metadata assertions.
async fn drop_sanitizer_columns(admin: &Client) {
    #[derive(clickhouse::Row, Deserialize)]
    struct PolicyName {
        database: String,
        table: String,
        short_name: String,
    }
    let policies: Vec<PolicyName> = admin
        .query(
            "SELECT database, table, short_name FROM system.row_policies \
             WHERE startsWith(short_name, 'turmeric_r_')",
        )
        .fetch_all()
        .await
        .expect("restricted policies");
    for policy in policies {
        exec(
            admin,
            &format!(
                "DROP POLICY IF EXISTS `{}` ON `{}`.`{}`",
                policy.short_name, policy.database, policy.table
            ),
        )
        .await;
    }
    let users: Vec<ColumnName> = admin
        .query("SELECT name FROM system.users WHERE startsWith(name, 'turmeric_r_')")
        .fetch_all()
        .await
        .expect("restricted users");
    for user in users {
        exec(admin, &format!("DROP USER IF EXISTS `{}`", user.name)).await;
    }
    let names: Vec<ColumnName> = admin
        .query(
            "SELECT name FROM system.columns \
             WHERE database = 'turmeric' AND table = 'events' \
             AND (name LIKE 'trp_%' OR name LIKE 'alias_%')",
        )
        .fetch_all()
        .await
        .expect("sanitizer columns");
    for column in names {
        exec(
            admin,
            &format!(
                "ALTER TABLE turmeric.events DROP COLUMN IF EXISTS {}",
                column.name
            ),
        )
        .await;
    }
    exec(admin, "DROP DICTIONARY IF EXISTS turmeric.hidden_keys").await;
    exec(admin, "DROP TABLE IF EXISTS turmeric.hidden_key_rows SYNC").await;
    exec(admin, "DROP DATABASE IF EXISTS turmeric_internal SYNC").await;
    let databases: Vec<ColumnName> = admin
        .query("SELECT name FROM system.databases WHERE startsWith(name, 'turmeric_r_')")
        .fetch_all()
        .await
        .expect("restricted databases");
    for database in databases {
        // `SYNC`: a surface owns materialized views over the shared events
        // table. An asynchronous drop leaves their dependency edge on that
        // table behind while the view is already unresolvable, and the next
        // shared-table `ALTER` then fails with `UNKNOWN_TABLE`.
        exec(
            admin,
            &format!("DROP DATABASE IF EXISTS `{}` SYNC", database.name),
        )
        .await;
    }
}

async fn exec(admin: &Client, sql: &str) {
    admin.query(sql).execute().await.unwrap_or_else(|error| {
        panic!("statement failed: {error}: {sql}");
    });
}

#[derive(Debug, clickhouse::Row, Deserialize)]
struct Count {
    rows: u64,
}

#[derive(Debug, clickhouse::Row, Deserialize)]
struct Value {
    value: String,
}

async fn count(client: &Client, sql: &str) -> u64 {
    client
        .query(sql)
        .fetch_one::<Count>()
        .await
        .unwrap_or_else(|error| panic!("count query failed: {error}: {sql}"))
        .rows
}

async fn text(client: &Client, sql: &str) -> String {
    client
        .query(sql)
        .fetch_one::<Value>()
        .await
        .unwrap_or_else(|error| panic!("value query failed: {error}: {sql}"))
        .value
}

/// The error text of a statement that must be refused for an authorization,
/// readonly or quota reason. Parser and missing-object errors are never
/// accepted: the fixture proves the target exists, so only enforcement may
/// explain the refusal.
async fn expect_refused(client: &Client, sql: &str, what: &str) -> String {
    let error = match client.query(sql).execute().await {
        Ok(()) => panic!("{what} must be refused, but succeeded: {sql}"),
        Err(error) => error,
    };
    let message = error.to_string();
    let refused = [
        "ACCESS_DENIED",
        "Not enough privileges",
        "necessary to have the grant",
        "READONLY",
        "QUOTA_EXCEEDED",
        "SETTING_CONSTRAINT_VIOLATION",
    ]
    .iter()
    .any(|fragment| message.contains(fragment));
    assert!(refused, "{what} was not refused by enforcement: {message}");
    for parser in ["SYNTAX_ERROR", "UNKNOWN_IDENTIFIER", "UNKNOWN_TABLE"] {
        assert!(
            !message.contains(parser),
            "{what} failed parsing or lookup, not enforcement: {message}"
        );
    }
    message
}

async fn expect_err(client: &Client, sql: &str, what: &str) {
    expect_refused(client, sql, what).await;
}

async fn expect_fetch_err(client: &Client, sql: &str, what: &str) -> String {
    let error = match client.query(sql).fetch_one::<Count>().await {
        Ok(_) => panic!("{what} must fail, but succeeded: {sql}"),
        Err(error) => error,
    };
    let message = error.to_string();
    for parser in ["SYNTAX_ERROR", "UNKNOWN_IDENTIFIER", "UNKNOWN_TABLE"] {
        assert!(
            !message.contains(parser),
            "{what} failed parsing or lookup, not enforcement: {message}"
        );
    }
    message
}

/// A catalogue or filtered route may be refused by authorization or return
/// zero rows; a row is the failure, and an unrelated parser error is not a
/// denial.
async fn assert_no_rows(client: &Client, sql: &str, what: &str) {
    match client.query(sql).fetch_one::<Count>().await {
        Err(error) => {
            let message = error.to_string();
            assert!(
                message.contains("ACCESS_DENIED")
                    || message.contains("Not enough privileges")
                    || message.contains("necessary to have the grant"),
                "{what} failed for a non-authorization reason: {message}: {sql}"
            );
        }
        Ok(row) => assert_eq!(row.rows, 0, "{what} returned rows: {sql}"),
    }
}

fn as_user(url: &str, credentials: &Credentials) -> Client {
    Client::default()
        .with_url(url)
        .with_user(&credentials.user)
        .with_password(&credentials.password)
}

fn access(
    project: &Project,
    restrictions: Restrictions,
    authority: &str,
    revision: i64,
) -> EffectiveAccess {
    EffectiveAccess {
        project_id: project.id,
        subject: AccessSubject::Member(Uuid::new_v4()),
        authority: Authority {
            id: authority.to_owned(),
            revision,
        },
        scope: EffectiveScope::Restricted(restrictions),
        policies: Vec::new(),
    }
}

fn unrestricted(project: &Project) -> EffectiveAccess {
    EffectiveAccess {
        project_id: project.id,
        subject: AccessSubject::Member(Uuid::new_v4()),
        authority: Authority {
            id: "sha256:unassigned".to_owned(),
            revision: 0,
        },
        scope: EffectiveScope::Unrestricted,
        policies: Vec::new(),
    }
}

fn is_string(source: FilterSource, key: &str, value: &str) -> PropertyFilter {
    PropertyFilter {
        source,
        group_type: None,
        key: key.to_owned(),
        operator: FilterOperator::Is,
        values: vec![FilterValue::String(value.to_owned())],
    }
}

fn number_lt(key: &str, value: f64) -> PropertyFilter {
    PropertyFilter {
        source: FilterSource::Event,
        group_type: None,
        key: key.to_owned(),
        operator: FilterOperator::Lt,
        values: vec![FilterValue::Number(value)],
    }
}

fn is_not_set(source: FilterSource, key: &str) -> PropertyFilter {
    PropertyFilter {
        source,
        group_type: None,
        key: key.to_owned(),
        operator: FilterOperator::IsNotSet,
        values: Vec::new(),
    }
}

/// Predicate P of the fixture: event `env` is the string `prod`.
fn predicate_prod() -> PropertyFilter {
    is_string(FilterSource::Event, "env", "prod")
}

/// Predicate Q of the fixture: event `tier` is less than 3 (a number).
fn predicate_low_tier() -> PropertyFilter {
    number_lt("tier", 3.0)
}

fn main_restrictions() -> Restrictions {
    Restrictions {
        predicates: vec![predicate_prod(), predicate_low_tier()],
        hidden_columns: vec![
            ColumnSelector::EventsRelease,
            ColumnSelector::EventsClientTs,
        ],
        hidden_keys: vec![
            KeySelector::Event("email".to_owned()),
            KeySelector::Event("a.b".to_owned()),
            KeySelector::Person("ssn".to_owned()),
        ],
    }
}

#[tokio::test]
async fn restricted_readers() {
    let _serial = SERIAL.lock().await;
    let Some(url) = clickhouse_url() else {
        return;
    };
    let admin = turmeric_store::client(&url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("migrate schema");
    drop_sanitizer_columns(&admin).await;

    let suffix = Uuid::new_v4().simple().to_string();
    let a = project(&format!("rsa-{suffix}"));
    let b = project(&format!("rsb-{suffix}"));
    let plain = project(&format!("rsu-{suffix}"));

    // ------------------------------------------------------------------
    // Fixtures. Admin-visible sentinels prove each value exists; the
    // restricted assertions below then prove it cannot be reached.
    // ------------------------------------------------------------------
    insert_events(
        &admin,
        &a.ch_project_id,
        &[
            Event {
                distinct_id: "anon-a1",
                session_id: "s-mix",
                offset: 1,
                properties: serde_json::json!({
                    "env": "prod", "tier": 2, "email": "EV-SENTRY-1",
                    "a.b": "DOTTED-SENTRY", "a": {"b": "NESTED-VISIBLE"}
                }),
                person_properties: serde_json::json!({
                    "plan": "pro", "email": "PERSON-EMAIL-VISIBLE", "ssn": "PP-SENTRY"
                }),
                release: "REL-SENTRY-1",
            },
            Event {
                distinct_id: "anon-a2",
                session_id: "s-mix",
                offset: 2,
                properties: serde_json::json!({"env": "dev", "tier": 1, "email": "EV-SENTRY-DEV"}),
                person_properties: serde_json::json!({
                    "plan": "pro", "email": "PERSON-EMAIL-VISIBLE", "ssn": "PP-SENTRY"
                }),
                release: "REL-2",
            },
            Event {
                distinct_id: "anon-a1",
                session_id: "s-high",
                offset: 3,
                properties: serde_json::json!({"env": "prod", "tier": 9, "email": "EV-SENTRY-HIGH"}),
                person_properties: serde_json::json!({
                    "plan": "pro", "ssn": "PP-SENTRY", "email": "PERSON-EMAIL-VISIBLE"
                }),
                release: "REL-3",
            },
            Event {
                distinct_id: "anon-a1",
                session_id: "s-miss",
                offset: 4,
                properties: serde_json::json!({"tier": 1, "email": "EV-SENTRY-MISS"}),
                person_properties: serde_json::json!({"plan": "pro", "ssn": "PP-SENTRY"}),
                release: "REL-4",
            },
            Event {
                distinct_id: "anon-a1",
                session_id: "s-prod",
                offset: 5,
                properties: serde_json::json!({"env": "prod", "tier": 1}),
                person_properties: serde_json::json!({}),
                release: "REL-5",
            },
            Event {
                distinct_id: "anon-b1",
                session_id: "s-bob",
                offset: 6,
                properties: serde_json::json!({"env": "prod", "tier": 1, "email": "EV-SENTRY-BOB"}),
                person_properties: serde_json::json!({"plan": "free", "ssn": "PP-SENTRY-BOB"}),
                release: "REL-6",
            },
            Event {
                distinct_id: "anon-a1",
                session_id: "s-typed",
                offset: 7,
                properties: serde_json::json!({"env": "prod", "tier": "2", "email": "EV-SENTRY-TYPED"}),
                person_properties: serde_json::json!({"plan": "pro"}),
                release: "REL-7",
            },
            Event {
                distinct_id: "anon-a1",
                session_id: "s-null",
                offset: 8,
                properties: serde_json::json!({"env": null, "tier": 1, "email": "EV-SENTRY-NULL"}),
                person_properties: serde_json::json!({"plan": "pro"}),
                release: "REL-8",
            },
            Event {
                distinct_id: "anon-c1",
                session_id: "s-carol",
                offset: 9,
                properties: serde_json::json!({"env": "prod", "tier": 1}),
                person_properties: serde_json::json!({}),
                release: "REL-9",
            },
            Event {
                distinct_id: "anon-u1",
                session_id: "s-unmapped",
                offset: 10,
                properties: serde_json::json!({"env": "dev", "tier": 1}),
                person_properties: serde_json::json!({"plan": "pro"}),
                release: "REL-10",
            },
        ],
    )
    .await;
    insert_events(
        &admin,
        &b.ch_project_id,
        &[Event {
            distinct_id: "anon-b-ob",
            session_id: "s-b",
            offset: 10,
            properties: serde_json::json!({"env": "prod", "tier": 1, "email": "B-SENTRY"}),
            person_properties: serde_json::json!({"plan": "pro", "ssn": "B-PP-SENTRY"}),
            release: "B-REL",
        }],
    )
    .await;

    // Identity aliases: anon-a1 and anon-a2 are one person; bob is another.
    for (project_id, distinct_id, person_id) in [
        (&a.ch_project_id, "anon-a1", "alice"),
        (&a.ch_project_id, "anon-a2", "alice"),
        (&a.ch_project_id, "anon-b1", "bob"),
        (&b.ch_project_id, "anon-b-ob", "bob"),
    ] {
        admin
            .query(
                "INSERT INTO turmeric.person_distinct_id \
                 (project_id, distinct_id, person_id, version, expire_at) \
                 VALUES (?, ?, ?, 1, now() + INTERVAL 1 DAY)",
            )
            .bind(project_id)
            .bind(distinct_id)
            .bind(person_id)
            .execute()
            .await
            .expect("identity fixture");
    }

    // Definition mirrors: one row per project. They are not restricted values,
    // but the surface must expose only the authorized project's rows.
    for (project_id, name) in [(&a.ch_project_id, "def-a"), (&b.ch_project_id, "def-b")] {
        admin
            .query(
                "INSERT INTO turmeric.virtual_events \
                 (project_id, name, definition, version, updated_at, deleted) \
                 VALUES (?, ?, '{\"matchers\":[{\"event\":\"x\",\"filters\":[]}]}', 1, now64(6), 0)",
            )
            .bind(project_id)
            .bind(name)
            .execute()
            .await
            .expect("definition fixture");
        admin
            .query(
                "INSERT INTO turmeric.lookup_rows \
                 (project_id, name, key, value, version, deleted) \
                 VALUES (?, 'lookup', 'k', 'v', 1, 0)",
            )
            .bind(project_id)
            .execute()
            .await
            .expect("lookup fixture");
    }

    // A materialized alias duplicating a hidden raw key. It must exist while
    // the surfaces are provisioned so the exclusion is proven against a real
    // duplicate column, not a hypothetical one.
    let alias = format!("alias_{suffix}");
    exec(
        &admin,
        &format!(
            "ALTER TABLE turmeric.events ADD COLUMN IF NOT EXISTS {alias} String MATERIALIZED \
             JSONExtractString(properties, 'email')"
        ),
    )
    .await;

    // Admin proof: every sentinel exists in raw storage.
    assert!(
        count(&admin, "SELECT count() AS rows FROM turmeric.events").await >= 10,
        "admin sees the seeded rows"
    );
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT count() AS rows FROM turmeric.events \
                 WHERE properties LIKE '%EV-SENTRY%' AND project_id = '{}'",
                a.ch_project_id
            ),
        )
        .await,
        7,
        "raw event sentinels exist"
    );
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT count() AS rows FROM turmeric.events \
                 WHERE person_properties LIKE '%PP-SENTRY%' AND project_id = '{}'",
                a.ch_project_id
            ),
        )
        .await,
        5,
        "raw person sentinels exist"
    );
    assert_eq!(
        text(
            &admin,
            &format!(
                "SELECT JSONExtractString(properties, 'email') AS value FROM turmeric.events \
                 WHERE project_id = '{}' AND properties LIKE '%EV-SENTRY-1\"%' LIMIT 1",
                a.ch_project_id
            ),
        )
        .await,
        "EV-SENTRY-1"
    );
    assert_eq!(
        text(
            &admin,
            &format!(
                "SELECT JSONExtractString(properties, 'a.b') AS value \
                 FROM turmeric.events WHERE project_id = '{}' \
                 AND JSONHas(properties, 'a.b') LIMIT 1",
                a.ch_project_id
            ),
        )
        .await,
        "DOTTED-SENTRY",
        "the literal dotted key exists in raw storage"
    );
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT count() AS rows FROM turmeric.events \
                 WHERE {alias} LIKE 'EV-SENTRY%' AND project_id = '{}'",
                a.ch_project_id
            ),
        )
        .await,
        7,
        "the materialized alias duplicates a hidden key"
    );
    // The mixed-visibility session holds two events; the aggregate is real.
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT countMerge(event_count) AS rows FROM turmeric.sessions \
                 WHERE project_id = '{}' AND session_id = 's-mix'",
                a.ch_project_id
            ),
        )
        .await,
        2
    );

    // Project B's reader and identity dictionary are real before a restricted
    // credential claims B routes are denied: a missing object would not prove
    // authorization.
    ensure_project(&admin, &b)
        .await
        .expect("provision project B reader");
    admin
        .query(&format!(
            "SYSTEM RELOAD DICTIONARY turmeric.`person_identity_{}`",
            b.ch_project_id
        ))
        .execute()
        .await
        .expect("reload B identity dictionary");
    assert_eq!(
        text(
            &admin,
            &format!(
                "SELECT dictGetOrDefault('turmeric.person_identity_{}', 'person_id', \
                 tuple('anon-b-ob'), '') AS value",
                b.ch_project_id
            ),
        )
        .await,
        "bob",
        "project B's identity dictionary is real"
    );

    // ------------------------------------------------------------------
    // Provision the five restriction shapes.
    // ------------------------------------------------------------------
    let main = main_restrictions();
    let authority = "sha256:restricted-main";
    let main_access = access(&a, main.clone(), authority, 5);
    let main_surface = restricted_surface_name(&a.ch_project_id, &main)
        .expect("surface name")
        .0;
    assert!(
        matches!(
            ensure_restricted(&admin, &a, &unrestricted(&a)).await,
            Err(turmeric_chaccess::Error::Unrestricted)
        ),
        "an unassigned subject is a deliberate project-reader context, not a surface"
    );
    let main_credentials = ensure_restricted(&admin, &a, &main_access)
        .await
        .expect("provision main surface")
        .expect("the first provision returns credentials once");
    assert!(
        ensure_restricted(&admin, &a, &main_access)
            .await
            .expect("re-provision main surface")
            .is_none(),
        "a repeat call keeps the existing password"
    );
    // The writer contract is INSERT/SELECT on turmeric.* (and its existing
    // KILL/process privileges); no dictGet on surface objects. A nonempty JSON
    // event must insert after a sanitizer column exists.
    let writer_user = format!("writer_{suffix}");
    exec(
        &admin,
        &format!("CREATE USER `{writer_user}` IDENTIFIED BY 'writer-pw'"),
    )
    .await;
    exec(
        &admin,
        &format!("GRANT INSERT, SELECT, dictGet ON turmeric.* TO `{writer_user}`"),
    )
    .await;
    let writer_client = turmeric_store::client(&url, &writer_user, "writer-pw");
    insert_events(
        &writer_client,
        &a.ch_project_id,
        &[Event {
            distinct_id: "writer-d1",
            session_id: "writer-s1",
            offset: 11,
            properties: serde_json::json!({"env": "writer", "tier": 99}),
            person_properties: serde_json::json!({"plan": "none"}),
            release: "writer-rel",
        }],
    )
    .await;
    exec(&admin, &format!("DROP USER `{writer_user}`")).await;

    let hiding = Restrictions {
        hidden_columns: vec![ColumnSelector::EventsRelease],
        hidden_keys: vec![KeySelector::Event("email".to_owned())],
        ..Restrictions::default()
    };
    let hiding_access = access(&a, hiding.clone(), "sha256:restricted-hiding", 1);
    let hiding_credentials = ensure_restricted(&admin, &a, &hiding_access)
        .await
        .expect("provision hiding surface")
        .expect("credentials");

    let rows = Restrictions {
        predicates: vec![predicate_prod()],
        ..Restrictions::default()
    };
    let rows_access = access(&a, rows.clone(), "sha256:restricted-rows", 1);
    let rows_credentials = ensure_restricted(&admin, &a, &rows_access)
        .await
        .expect("provision row-only surface")
        .expect("credentials");

    let persons = Restrictions {
        predicates: vec![is_string(FilterSource::Person, "plan", "pro")],
        ..Restrictions::default()
    };
    let persons_access = access(&a, persons.clone(), "sha256:restricted-persons", 1);
    let persons_credentials = ensure_restricted(&admin, &a, &persons_access)
        .await
        .expect("provision person surface")
        .expect("credentials");

    let absent = Restrictions {
        predicates: vec![is_not_set(FilterSource::Person, "plan")],
        ..Restrictions::default()
    };
    let absent_access = access(&a, absent.clone(), "sha256:restricted-absent", 1);
    let absent_credentials = ensure_restricted(&admin, &a, &absent_access)
        .await
        .expect("provision person-absent surface")
        .expect("credentials");

    // Identity dictionaries must observe the seeded mappings.
    admin
        .query(&format!(
            "SYSTEM RELOAD DICTIONARY turmeric.`person_identity_{}`",
            a.ch_project_id
        ))
        .execute()
        .await
        .expect("reload identity dictionary");

    let main_client = as_user(&url, &main_credentials);
    // The secured replay projection is evaluable by the reader and is
    // session-all-or-nothing: a wholly permitted session is visible, a mixed
    // session is not. Inserting an excluded event after provisioning must
    // close the permitted session at the next query without a dictionary
    // reload; deleting that event again must not reopen it.
    let now = Utc::now();
    let replay = |session: &str, seq: u64| ReplayChunk {
        session_id: session.to_owned(),
        distinct_id: String::new(),
        seq,
        object_key: format!("replay/{}/{session}/{seq}/chunk", a.ch_project_id),
        first_ts: now,
        last_ts: now,
        bytes: 1,
        bytes_stored: 1,
        raw_bytes: 0,
        asset_refs: Vec::new(),
        key_ref: "keys/session".into(),
        received_at: now,
    };
    turmeric_store::capture::insert_replay(
        &admin,
        &IngestedReplayIndex {
            project_id: a.ch_project_id.clone(),
            records: vec![replay("s-prod", 0), replay("s-mix", 0)],
        },
        &a.ch_project_id,
        365,
    )
    .await
    .expect("replay index fixture");
    let replay_count = |session: &str| {
        let client = main_client.clone();
        let surface = main_surface.clone();
        let project = a.ch_project_id.clone();
        let session = session.to_owned();
        async move {
            count(
                &client,
                &format!(
                    "SELECT count() AS rows FROM {surface}.replay_index \
                     WHERE project_id = '{project}' AND session_id = '{session}'"
                ),
            )
            .await
        }
    };
    assert_eq!(replay_count("s-prod").await, 1, "a permitted session");
    assert_eq!(replay_count("s-mix").await, 0, "a mixed session");
    insert_events(
        &admin,
        &a.ch_project_id,
        &[Event {
            distinct_id: "anon-a1",
            session_id: "s-prod",
            offset: 20,
            properties: serde_json::json!({"env": "dev", "tier": 1}),
            person_properties: serde_json::json!({}),
            release: "REL-EXCLUDED",
        }],
    )
    .await;
    assert_eq!(
        replay_count("s-prod").await,
        0,
        "a newly mixed session is denied without a reload"
    );
    admin
        .query(
            "ALTER TABLE turmeric.events DELETE WHERE project_id = ? AND session_id = ? \
             AND JSONExtractString(properties, 'env') = 'dev'",
        )
        .bind(&a.ch_project_id)
        .bind("s-prod")
        .with_setting("mutations_sync", "2")
        .execute()
        .await
        .expect("expire the excluded event");
    assert_eq!(
        replay_count("s-prod").await,
        0,
        "an expired excluded event does not reopen the session"
    );
    let hiding_client = as_user(&url, &hiding_credentials);
    let rows_client = as_user(&url, &rows_credentials);
    let persons_client = as_user(&url, &persons_credentials);
    let absent_client = as_user(&url, &absent_credentials);
    let hiding_surface = restricted_surface_name(&a.ch_project_id, &hiding)
        .expect("name")
        .0;
    let rows_surface = restricted_surface_name(&a.ch_project_id, &rows)
        .expect("name")
        .0;
    let persons_surface = restricted_surface_name(&a.ch_project_id, &persons)
        .expect("name")
        .0;

    #[derive(clickhouse::Row, Deserialize)]
    struct DictionaryLifetime {
        lifetime_min: u64,
        lifetime_max: u64,
    }
    let person_lifetime: DictionaryLifetime = admin
        .query(
            "SELECT lifetime_min, lifetime_max FROM system.dictionaries \
             WHERE database = ? AND name = 'person_pass'",
        )
        .bind(&persons_surface)
        .fetch_one()
        .await
        .expect("person dictionary lifetime");
    assert_eq!(
        (person_lifetime.lifetime_min, person_lifetime.lifetime_max),
        (60, 120),
        "person dictionary reloads are amortized over a bounded lifetime"
    );
    let absent_surface = restricted_surface_name(&a.ch_project_id, &absent)
        .expect("name")
        .0;

    // ------------------------------------------------------------------
    // The main surface: exact P AND Q population, masks, safe JSON.
    // ------------------------------------------------------------------
    let surface_events = format!("{main_surface}.events");
    let population = format!("SELECT count() AS rows FROM {surface_events}");
    assert_eq!(
        count(&main_client, &population).await,
        4,
        "P AND Q population is nonempty and exact"
    );

    // A Paths statement compiles against the surface view: the canonical
    // projection with the sanitized `properties` and no stored property
    // column, so the same statement runs on a surface that hides a JSON key
    // (its sanitizer column substitutes for `properties`) and an event filter
    // on `$pathname` stays on the JSON the view exposes, never `prop_*`.
    let paths_insight: turmeric_query::Insight = serde_json::from_value(serde_json::json!({
        "version": 1,
        "date_range": {"type": "absolute", "since": "2026-10-20T00:00:00Z", "until": "2026-10-21T00:00:00Z"},
        "interval": "day",
        "filters": [{"source": "event", "key": "$pathname", "operator": "contains", "values": [{"type": "string", "value": "/"}]}],
        "insight": {"kind": "paths", "direction": "forward", "start": {"source": "url", "path": "/"}, "max_steps": 2}
    }))
    .expect("paths insight");
    struct SurfaceCap<'a> {
        client: &'a Client,
        project: &'a str,
        events: String,
        identity: String,
    }
    impl turmeric_query::ReadCapability for SurfaceCap<'_> {
        fn client(&self) -> &Client {
            self.client
        }
        fn ch_project_id(&self) -> &str {
            self.project
        }
        fn event_source(&self) -> &str {
            &self.events
        }
        fn identity_source(&self) -> &str {
            &self.identity
        }
        fn has_materialized_properties(&self) -> bool {
            false
        }
        fn restrictions(&self) -> Option<&turmeric_query::Restrictions> {
            None
        }
    }
    for (surface, client) in [
        (&main_surface, &main_client),
        (&hiding_surface, &hiding_client),
        (&rows_surface, &rows_client),
    ] {
        let cap = SurfaceCap {
            client,
            project: &a.ch_project_id,
            events: format!("{surface}.events"),
            identity: format!("person_identity_{}", a.ch_project_id),
        };
        let paths = turmeric_query::compile_with_capability(
            &paths_insight,
            turmeric_query::CompileContext {
                project_id: &a.ch_project_id,
                timezone: "UTC",
                now: Utc::now(),
                test_account_filters: &[],
            },
            turmeric_query::Definitions::none(),
            &cap,
        )
        .expect("compile paths over the surface view");
        paths
            .execute(&cap)
            .await
            .expect("the surface view runs the paths statement");
    }
    let expected = format!(
        "SELECT count() AS rows FROM turmeric.events WHERE project_id = '{}' \
         AND JSONHas(properties, 'env') AND JSONType(properties, 'env') = 'String' \
         AND JSONExtractString(properties, 'env') = 'prod' \
         AND JSONType(properties, 'tier') IN ('Int64', 'UInt64', 'Double') \
         AND JSONExtract(properties, 'tier', 'Nullable(Float64)') < 3",
        a.ch_project_id
    );
    assert_eq!(
        count(&admin, &expected).await,
        4,
        "admin proves the same exact set"
    );
    // Exactly the excluded rows are absent: dev, tier 9, missing env, null
    // env, and the string-typed tier.
    for (session, what) in [
        ("s-high", "tier boundary"),
        ("s-miss", "missing key"),
        ("s-typed", "typed boundary"),
        ("s-null", "null value"),
    ] {
        assert_eq!(
            count(
                &main_client,
                &format!("{population} WHERE session_id = '{session}'"),
            )
            .await,
            0,
            "{what} excluded"
        );
    }
    assert_eq!(
        count(
            &main_client,
            &format!("{population} WHERE session_id = 's-mix'"),
        )
        .await,
        1,
        "one of the mixed session's two rows is visible"
    );
    // Hidden physical columns read as SQL NULL; visible columns are exact.
    assert_eq!(
        count(
            &main_client,
            &format!("SELECT count() AS rows FROM {surface_events} WHERE NOT isNull(release)"),
        )
        .await,
        0,
        "hidden physical releases read as SQL NULL"
    );
    assert_eq!(
        count(
            &main_client,
            &format!("SELECT count() AS rows FROM {surface_events} WHERE NOT isNull(client_ts)"),
        )
        .await,
        0,
        "hidden physical client_ts reads as SQL NULL"
    );
    // Hidden event keys are gone from raw JSON, JSONExtract and enumeration.
    assert_eq!(
        count(
            &main_client,
            &format!(
                "SELECT count() AS rows FROM {surface_events} \
                 WHERE properties LIKE '%EV-SENTRY%' OR person_properties LIKE '%PP-SENTRY%'"
            ),
        )
        .await,
        0,
        "raw sanitized JSON contains no hidden value"
    );
    assert_eq!(
        count(
            &main_client,
            &format!(
                "SELECT count() AS rows FROM {surface_events} \
                 WHERE JSONExtractString(properties, 'email') != '' \
                 OR has(JSONExtractKeys(properties), 'email')"
            ),
        )
        .await,
        0,
        "JSONExtract and key enumeration cannot recover a hidden event key"
    );
    assert_eq!(
        count(
            &main_client,
            &format!(
                "SELECT count() AS rows FROM {surface_events} \
                 WHERE has(JSONExtractKeys(person_properties), 'ssn') \
                 OR JSONExtractString(person_properties, 'ssn') != ''"
            ),
        )
        .await,
        0,
        "person keys hide independently"
    );
    assert_eq!(
        count(
            &main_client,
            &format!(
                "SELECT count() AS rows FROM {surface_events} \
                 WHERE JSONHas(properties, 'a.b') \
                 OR has(JSONExtractKeys(properties), 'a.b')"
            ),
        )
        .await,
        0,
        "a literal dotted key is removed, not just its value"
    );
    assert_eq!(
        text(
            &main_client,
            &format!(
                "SELECT JSONExtractString(properties, 'a.b') AS value \
                 FROM {surface_events} LIMIT 1"
            ),
        )
        .await,
        "",
        "a removed dotted key cannot be extracted"
    );
    assert_eq!(
        text(
            &main_client,
            &format!(
                "SELECT JSONExtractString(properties, 'a', 'b') AS value \
                 FROM {surface_events} WHERE session_id = 's-mix' \
                 AND JSONHas(properties, 'a') LIMIT 1"
            ),
        )
        .await,
        "NESTED-VISIBLE",
        "dotted selectors are literal keys, so a nested object is a different key"
    );
    // Same-name keys: only the event namespace hides `email`; the person
    // namespace keeps its own `email` value.
    assert_eq!(
        text(
            &main_client,
            &format!(
                "SELECT JSONExtractString(person_properties, 'email') AS value \
                 FROM {surface_events} WHERE session_id = 's-mix' LIMIT 1"
            ),
        )
        .await,
        "PERSON-EMAIL-VISIBLE",
        "a same-name person key survives event-key hiding"
    );
    assert_eq!(
        count(
            &main_client,
            &format!(
                "SELECT count() AS rows FROM {surface_events} \
                 WHERE JSONExtractString(properties, 'env') = 'prod' \
                 AND JSONExtract(properties, 'tier', 'Nullable(Float64)') < 3"
            ),
        )
        .await,
        4,
        "visible values stay usable through expressions"
    );
    // SELECT * resolves to the canonical shape and the same population.
    assert_eq!(
        count(
            &main_client,
            &format!("SELECT count() AS rows FROM (SELECT * FROM {surface_events})"),
        )
        .await,
        4
    );
    // Subqueries and joins over the surface keep the same population.
    assert_eq!(
        count(
            &main_client,
            &format!(
                "SELECT count() AS rows FROM {surface_events} \
                 WHERE distinct_id IN (SELECT distinct_id FROM {surface_events})"
            ),
        )
        .await,
        4
    );
    assert_eq!(
        count(
            &main_client,
            &format!(
                "SELECT count() AS rows FROM (SELECT uuid FROM {surface_events}) a \
                 INNER JOIN (SELECT uuid FROM {surface_events}) b ON a.uuid = b.uuid"
            ),
        )
        .await,
        4
    );
    // Session analysis recomputes from the surface: the mixed session has one
    // visible event although its precomputed aggregate counts two.
    assert_eq!(
        count(
            &main_client,
            &format!("SELECT count() AS rows FROM {surface_events} WHERE session_id = 's-mix'"),
        )
        .await,
        1,
        "a mixed-visibility session recomputes from the restricted events"
    );
    // Identity resolution through the project dictionary works...
    assert_eq!(
        text(
            &main_client,
            &format!(
                "SELECT dictGetOrDefault('turmeric.person_identity_{}', 'person_id', \
                 tuple('anon-a1'), '') AS value",
                a.ch_project_id
            ),
        )
        .await,
        "alice"
    );
    // ...and unique persons count the visible rows' resolved identities.
    assert_eq!(
        count(
            &main_client,
            &format!(
                "SELECT uniqExact(dictGetOrDefault('turmeric.person_identity_{}', 'person_id', \
                 tuple(distinct_id), distinct_id)) AS rows FROM {surface_events}",
                a.ch_project_id
            ),
        )
        .await,
        3,
        "alice's two aliases collapse; bob and the unmapped distinct id are distinct"
    );
    // The compiler's lease guard executes on the restricted credential and is
    // the only system-ish capability it needs.
    assert_eq!(
        count(
            &main_client,
            &format!(
                "WITH (SELECT throwIf(toUnixTimestamp64Milli(now64(3)) > 4102444800000, 'lease expired')) \
                 AS lease_guard SELECT count() AS rows FROM (SELECT uuid FROM {surface_events}) WHERE lease_guard = 0"
            ),
        )
        .await,
        4
    );
    let lease = expect_fetch_err(
        &main_client,
        &format!(
            "WITH (SELECT throwIf(toUnixTimestamp64Milli(now64(3)) > 0, 'lease expired')) \
             AS lease_guard SELECT count() AS rows FROM (SELECT uuid FROM {surface_events}) WHERE lease_guard = 0"
        ),
        "an expired lease guard",
    )
    .await;
    assert!(lease.contains("lease expired"), "{lease}");
    // Project B is never visible, even with an explicit predicate.
    assert_eq!(
        count(
            &main_client,
            &format!("{population} WHERE project_id = '{}'", b.ch_project_id),
        )
        .await,
        0
    );

    // ------------------------------------------------------------------
    // Denied routes: raw values, aggregates, dictionaries, sources, system.
    // ------------------------------------------------------------------
    let policy_definition = format!("SHOW CREATE ROW POLICY {main_surface} ON turmeric.events");
    let source_view_definition = format!("SHOW CREATE VIEW {persons_surface}.person_pass_source");
    let ports = support::probe_ports();
    let remote_sql = format!(
        "SELECT count() AS rows FROM remote('127.0.0.1:{}', turmeric.events)",
        ports.clickhouse_native
    );
    let url_sql = format!(
        "SELECT count() AS rows FROM url('http://127.0.0.1:{}/', CSV, 'x UInt8')",
        ports.clickhouse_http
    );
    let s3_sql = format!(
        "SELECT count() AS rows FROM s3('http://127.0.0.1:{}/turmeric-ci/k', 'CSV', 'x UInt8')",
        ports.s3
    );
    let postgresql_sql = format!(
        "SELECT count() AS rows FROM postgresql('127.0.0.1:{}', 'turmeric', 't', 'u', 'p')",
        ports.postgres
    );
    for (sql, what) in [
        ("SELECT properties FROM turmeric.events", "raw event JSON"),
        (
            "SELECT person_properties FROM turmeric.events",
            "raw person JSON",
        ),
        ("SELECT release FROM turmeric.events", "raw hidden column"),
        ("SELECT * FROM turmeric.events", "raw events row"),
        (
            &format!("SELECT {alias} FROM turmeric.events"),
            "materialized alias duplicating a hidden key",
        ),
        (
            "SELECT count() AS rows FROM turmeric.sessions",
            "sessions aggregate",
        ),
        (
            "SELECT count() AS rows FROM turmeric.session_frustration",
            "session frustration view",
        ),
        (
            "SELECT count() AS rows FROM turmeric.usage_session_daily",
            "usage session view",
        ),
        (
            "SELECT sum(events) AS rows FROM turmeric.usage_daily",
            "usage daily",
        ),
        (
            "SELECT count() AS rows FROM turmeric.network",
            "network channel",
        ),
        (
            "SELECT count() AS rows FROM turmeric.errors",
            "errors channel",
        ),
        (
            "SELECT count() AS rows FROM turmeric.vitals",
            "vitals channel",
        ),
        (
            "SELECT bytes FROM turmeric.replay_index",
            "replay index ciphertext size",
        ),
        (
            &format!("SELECT count() AS rows FROM {main_surface}.eligible_sessions"),
            "replay eligibility view",
        ),
        (
            &format!("SELECT count() AS rows FROM {main_surface}.replay_admitted_mv"),
            "replay admission marker",
        ),
        (
            &format!("SELECT count() AS rows FROM {main_surface}.replay_excluded_mv"),
            "replay exclusion marker",
        ),
        (
            "SELECT count() AS rows FROM turmeric_internal.replay_session_state",
            "private replay admission state",
        ),
        (
            "SELECT count() AS rows FROM turmeric.person_distinct_id",
            "identity source table",
        ),
        (
            "SELECT count() AS rows FROM turmeric.person_identity",
            "global identity dictionary",
        ),
        (
            "SELECT dictGetOrDefault('turmeric.person_identity', 'person_id', \
             tuple('anon-a1'), '') AS value",
            "global identity lookup",
        ),
        (
            &format!(
                "SELECT count() AS rows FROM turmeric.`person_identity_{}`",
                b.ch_project_id
            ),
            "another project's dictionary",
        ),
        (
            "SELECT count() AS rows FROM system.processes",
            "process list",
        ),
        ("SELECT count() AS rows FROM system.parts", "parts"),
        ("SELECT count() AS rows FROM system.grants", "grants"),
        (remote_sql.as_str(), "remote()"),
        (url_sql.as_str(), "url()"),
        (
            "SELECT count() AS rows FROM file('/tmp/x', CSV, 'x UInt8')",
            "file()",
        ),
        (s3_sql.as_str(), "s3()"),
        (postgresql_sql.as_str(), "postgresql()"),
        (
            "SELECT count() AS rows FROM system.row_policies",
            "row policy catalog",
        ),
        (
            "SELECT count() AS rows FROM system.dictionaries",
            "dictionary catalog",
        ),
        ("SELECT count() AS rows FROM system.quotas", "quota catalog"),
        (policy_definition.as_str(), "row policy definition"),
        (
            source_view_definition.as_str(),
            "hidden predicate source view",
        ),
    ] {
        expect_denied(&main_client, sql, what).await;
    }
    // The fixture alias is an operator-created object, not provisioner state.
    // Its expression names a hidden key, so remove it before asserting that the
    // provisioner's own shared-table definition carries no key names.
    exec(
        &admin,
        &format!("ALTER TABLE turmeric.events DROP COLUMN IF EXISTS {alias}"),
    )
    .await;
    // Catalogue probes are filtered, not refused: a restricted credential sees
    // no object it cannot read, so neither the protected tables nor another
    // project can be discovered.
    for (sql, what) in [
        (
            "SELECT count() AS rows FROM system.columns \
             WHERE database = 'turmeric' AND table = 'sessions'",
            "system.columns for an unreadable table",
        ),
        (
            "SELECT count() AS rows FROM system.tables WHERE database = 'system'",
            "system.tables for system objects",
        ),
    ] {
        assert_no_rows(&main_client, sql, what).await;
    }
    // ClickHouse exposes object definitions implicitly. The shared table names
    // only the surface's ungranted hidden-key dictionary, never a key name or a
    // hidden value; the predicate literals live in the ungranted source view.
    let event_definition = text(
        &main_client,
        "SELECT create_table_query AS value FROM system.tables \
         WHERE database = 'turmeric' AND name = 'events'",
    )
    .await;
    assert!(
        !event_definition.contains("EV-SENTRY")
            && !event_definition.contains("PP-SENTRY")
            && !event_definition.contains("'email'")
            && !event_definition.contains("'a.b'")
            && !event_definition.contains("'ssn'"),
        "event metadata carries no hidden value or key name"
    );
    let sanitizer_definition = text(
        &main_client,
        "SELECT default_expression AS value FROM system.columns \
         WHERE database = 'turmeric' AND table = 'events' AND name LIKE 'trp_%' LIMIT 1",
    )
    .await;
    assert!(
        !sanitizer_definition.contains("EV-SENTRY")
            && !sanitizer_definition.contains("PP-SENTRY")
            && !sanitizer_definition.contains("'email'")
            && !sanitizer_definition.contains("'a.b'")
            && !sanitizer_definition.contains("'ssn'"),
        "sanitizer metadata carries no hidden value or key name"
    );
    assert_no_rows(
        &main_client,
        "SELECT count() AS rows FROM system.tables \
         WHERE database = 'turmeric' AND name = 'hidden_keys'",
        "ungranted hidden-key dictionary metadata",
    )
    .await;
    assert_no_rows(
        &main_client,
        "SELECT count() AS rows FROM system.tables WHERE database = 'turmeric_internal'",
        "private hidden-key registry metadata",
    )
    .await;
    assert_eq!(
        count(
            &admin,
            "SELECT count() AS rows FROM system.tables \
             WHERE database = 'turmeric_internal' AND name = 'hidden_key_rows'"
        )
        .await,
        1,
        "the private registry exists for the admin"
    );
    assert_eq!(
        count(
            &admin,
            "SELECT count() AS rows FROM system.tables \
             WHERE database = 'turmeric_internal' AND name = 'sanitizer_materializations'"
        )
        .await,
        1,
        "the private materialization ledger exists"
    );
    assert_eq!(
        count(
            &admin,
            "SELECT count() AS rows FROM system.grants \
             WHERE role_name = 'turmeric_ro' \
             AND (database = 'turmeric_internal' \
                  OR (database = 'turmeric' AND table = 'hidden_key_rows'))"
        )
        .await,
        0,
        "the shared role has no grant on the private or legacy registry"
    );
    expect_denied(
        &main_client,
        "SELECT count() AS rows FROM turmeric_internal.hidden_key_rows",
        "restricted reader private hidden-key registry",
    )
    .await;
    assert_no_rows(
        &persons_client,
        &format!(
            "SELECT count() AS rows FROM system.tables \
             WHERE database = '{persons_surface}' AND name = 'person_pass_source'"
        ),
        "ungranted person source view metadata",
    )
    .await;
    // Query logging is optional on the server; when it exists, its rows carry
    // statement literals, so the tenant must not read it.
    if count(
        &admin,
        "SELECT count() AS rows FROM system.tables \
         WHERE database = 'system' AND name = 'query_log'",
    )
    .await
        > 0
    {
        expect_denied(
            &main_client,
            "SELECT count() AS rows FROM system.query_log",
            "query log",
        )
        .await;
    }
    // Settings manipulation and write classes are refused outright.
    for (sql, what) in [
        (
            format!("SELECT count() AS rows FROM {surface_events} SETTINGS readonly = 0"),
            "SETTINGS readonly".to_owned(),
        ),
        (
            format!("SELECT count() AS rows FROM {surface_events} SETTINGS max_rows_to_read = 0"),
            "SETTINGS max_rows_to_read".to_owned(),
        ),
        (
            "INSERT INTO turmeric.events (project_id) VALUES ('x')".to_owned(),
            "INSERT".to_owned(),
        ),
        (
            "ALTER TABLE turmeric.events DELETE WHERE 1".to_owned(),
            "ALTER DELETE".to_owned(),
        ),
        (
            "CREATE TABLE turmeric.restricted_pwn (x UInt8)".to_owned(),
            "CREATE TABLE".to_owned(),
        ),
        (
            "DROP TABLE turmeric.events".to_owned(),
            "DROP TABLE".to_owned(),
        ),
        (
            "CREATE USER restricted_pwn".to_owned(),
            "CREATE USER".to_owned(),
        ),
        (
            "GRANT SELECT ON turmeric.events TO turmeric_ro".to_owned(),
            "GRANT without grant option".to_owned(),
        ),
        ("KILL QUERY WHERE 1".to_owned(), "KILL QUERY".to_owned()),
    ] {
        expect_err(&main_client, &sql, &what).await;
    }
    // The surface user holds no source grant, no system grant and no
    // database-wide grant.
    #[derive(Debug, clickhouse::Row, Deserialize)]
    struct GrantRow {
        access_type: String,
        database: Option<String>,
        table: Option<String>,
        column: Option<String>,
        is_partial_revoke: u8,
        grant_option: u8,
    }
    let grants: Vec<GrantRow> = admin
        .query(
            "SELECT toString(access_type) AS access_type, database, table, column, \
             is_partial_revoke, grant_option \
             FROM system.grants WHERE user_name = ?",
        )
        .bind(&main_surface)
        .fetch_all()
        .await
        .expect("read surface grants");
    let mut table_selects: Vec<&str> = grants
        .iter()
        .filter(|grant| {
            grant.access_type == "SELECT" && grant.is_partial_revoke == 0 && grant.table.is_some()
        })
        .filter_map(|grant| grant.table.as_deref())
        .collect();
    table_selects.sort_unstable();
    table_selects.dedup();
    assert_eq!(
        table_selects,
        vec![
            "endpoint_patterns",
            "events",
            "lookup_rows",
            "lookup_tables",
            "property_rules",
            "replay_index",
            "virtual_events"
        ],
        "the surface user holds SELECT only on its view and the definition mirrors"
    );
    // The events grant is column-scoped: the raw JSON the surface sanitizes and
    // the hidden physical columns are never named.
    let event_columns: Vec<&str> = grants
        .iter()
        .filter(|grant| {
            grant.access_type == "SELECT"
                && grant.is_partial_revoke == 0
                && grant.database.as_deref() == Some("turmeric")
                && grant.table.as_deref() == Some("events")
        })
        .filter_map(|grant| grant.column.as_deref())
        .collect();
    let sanitizer_properties = format!(
        "trp_{}_p",
        main_surface
            .strip_prefix("turmeric_r_")
            .expect("surface prefix")
    );
    let sanitizer_person = format!(
        "trp_{}_pp",
        main_surface
            .strip_prefix("turmeric_r_")
            .expect("surface prefix")
    );
    let mut event_columns = event_columns;
    event_columns.sort_unstable();
    let mut expected_columns = vec![
        "distinct_id",
        "event",
        "groups",
        "project_id",
        "received_at",
        "session_id",
        "span_id",
        "trace_id",
        "ts",
        "uuid",
        sanitizer_properties.as_str(),
        sanitizer_person.as_str(),
    ];
    expected_columns.sort_unstable();
    assert_eq!(
        event_columns, expected_columns,
        "the events grant is exactly the visible projection"
    );
    for grant in &grants {
        assert_eq!(grant.grant_option, 0, "no grant option: {grant:?}");
        assert_ne!(
            grant.database.as_deref(),
            Some("system"),
            "no system grant: {grant:?}"
        );
        assert!(
            grant.database.as_deref() != Some("turmeric") || grant.table.is_some(),
            "no database-wide turmeric grant: {grant:?}"
        );
        let source = matches!(
            grant.access_type.as_str(),
            "REMOTE" | "REMOTE_SECURE" | "URL" | "FILE" | "S3" | "POSTGRES" | "MYSQL" | "MONGO"
        ) && grant.is_partial_revoke == 0;
        assert!(!source, "no source grant: {grant:?}");
    }
    assert!(
        grants.iter().all(|grant| !(grant.access_type == "SELECT"
            && grant.database.as_deref() == Some("turmeric")
            && grant.table.as_deref() == Some("events")
            && grant.column.is_none())),
        "a table-wide events grant would bypass the column projection"
    );
    assert!(
        grants
            .iter()
            .all(|grant| !(grant.database.as_deref() == Some("turmeric")
                && grant.table.as_deref() == Some("replay_index"))),
        "the raw replay index stays ungranted"
    );
    assert!(
        grants.iter().all(
            |grant| !(grant.database.as_deref() == Some(main_surface.as_str())
                && grant.table.as_deref() == Some("session_pass"))
        ),
        "no stale session-pass dictionary grant"
    );
    assert_eq!(grants.len(), 20, "the exact closed grant set");
    #[derive(Debug, clickhouse::Row, Deserialize)]
    struct RoleRow {
        granted_role_name: String,
    }
    let roles: Vec<RoleRow> = admin
        .query(
            "SELECT granted_role_name FROM system.role_grants \
             WHERE user_name = ? AND role_name IS NULL",
        )
        .bind(&main_surface)
        .fetch_all()
        .await
        .expect("surface roles");
    let role_names: Vec<&str> = roles
        .iter()
        .map(|role| role.granted_role_name.as_str())
        .collect();
    assert!(role_names.is_empty(), "no role membership: {role_names:?}");
    #[derive(Debug, clickhouse::Row, Deserialize)]
    struct ProfileRow {
        profile_name: Option<String>,
        role_name: Option<String>,
        setting_name: Option<String>,
        inherit_profile: Option<String>,
    }
    let profile: Vec<ProfileRow> = admin
        .query(
            "SELECT profile_name, role_name, setting_name, inherit_profile \
             FROM system.settings_profile_elements WHERE user_name = ?",
        )
        .bind(&main_surface)
        .fetch_all()
        .await
        .expect("surface profile");
    assert_eq!(profile.len(), 1, "exactly one settings-profile element");
    let element = &profile[0];
    assert_eq!(element.inherit_profile.as_deref(), Some("turmeric_ro"));
    assert!(
        element.profile_name.is_none()
            && element.role_name.is_none()
            && element.setting_name.is_none(),
        "no user-level setting overrides: {element:?}"
    );
    #[derive(Debug, clickhouse::Row, Deserialize)]
    struct QuotaRow {
        apply_to_list: Vec<String>,
    }
    let a_reader = ensure_project(&admin, &a)
        .await
        .expect("provision project A reader");
    let b_reader = ensure_project(&admin, &b)
        .await
        .expect("re-provision project B reader after the registry exists");
    for (label, reader) in [("A", &a_reader), ("B", &b_reader)] {
        expect_denied(
            &as_user(&url, reader),
            "SELECT count() AS rows FROM turmeric_internal.hidden_key_rows",
            &format!("project {label} reader private hidden-key registry"),
        )
        .await;
        expect_denied(
            &as_user(&url, reader),
            "SELECT dictGet('turmeric.hidden_keys', 'hidden', tuple('x', 'event', 'email'))",
            &format!("project {label} reader hidden-key dictionary"),
        )
        .await;
    }
    let project_quota: QuotaRow = admin
        .query("SELECT apply_to_list FROM system.quotas WHERE name = ?")
        .bind(turmeric_chaccess::project_quota_name(&a.ch_project_id))
        .fetch_one()
        .await
        .expect("project quota");
    let reader_name = format!("turmeric_ro_{}", a.ch_project_id);
    assert!(
        project_quota
            .apply_to_list
            .iter()
            .any(|user| user == &main_surface),
        "the surface is charged by the project quota"
    );
    assert!(
        project_quota
            .apply_to_list
            .iter()
            .any(|user| user == &reader_name),
        "the project reader shares the project quota: {:?}, expected {reader_name}",
        project_quota.apply_to_list
    );
    let shared_quota: QuotaRow = admin
        .query("SELECT apply_to_list FROM system.quotas WHERE name = ?")
        .bind("turmeric_ro")
        .fetch_one()
        .await
        .expect("shared quota");
    assert!(
        !shared_quota
            .apply_to_list
            .iter()
            .any(|user| user == &main_surface),
        "the surface is not charged twice"
    );
    assert!(
        !shared_quota
            .apply_to_list
            .iter()
            .any(|user| user == &reader_name),
        "the surfaced project reader left the shared quota"
    );
    // Definition mirrors are readable under the project guard only.
    assert_eq!(
        count(
            &main_client,
            "SELECT count() AS rows FROM turmeric.virtual_events",
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &main_client,
            "SELECT count() AS rows FROM turmeric.virtual_events WHERE name = 'def-b'",
        )
        .await,
        0,
        "another project's definition is not visible"
    );
    assert_eq!(
        count(
            &main_client,
            "SELECT count() AS rows FROM turmeric.lookup_rows",
        )
        .await,
        1
    );
    // Paths resolves the project's endpoint patterns through the same mirror,
    // so a restricted reader must be able to read it under the project policy.
    assert_eq!(
        count(
            &main_client,
            "SELECT count() AS rows FROM turmeric.endpoint_patterns",
        )
        .await,
        0
    );
    // The surface view exposes exactly the canonical projection; the alias is
    // not part of it.
    #[derive(Debug, clickhouse::Row, Deserialize)]
    struct ViewColumn {
        name: String,
    }
    let view_columns: Vec<ViewColumn> = admin
        .query(
            "SELECT name FROM system.columns WHERE database = ? AND table = 'events' \
             ORDER BY position",
        )
        .bind(&main_surface)
        .fetch_all()
        .await
        .expect("surface columns");
    let view_columns: Vec<&str> = view_columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    assert_eq!(
        view_columns,
        vec![
            "project_id",
            "uuid",
            "event",
            "distinct_id",
            "session_id",
            "ts",
            "client_ts",
            "received_at",
            "properties",
            "groups",
            "person_properties",
            "release",
            "trace_id",
            "span_id",
        ],
        "the surface is the closed canonical projection"
    );

    // The replay projection is closed the same way: the raw index's person
    // identifier, its session-bearing object key, ciphertext sizes and key
    // reference are not in it, so the secured view is not a route back to a
    // column the reader is denied.
    let replay_columns: Vec<ViewColumn> = admin
        .query(
            "SELECT name FROM system.columns WHERE database = ? AND table = 'replay_index' \
             ORDER BY position",
        )
        .bind(&main_surface)
        .fetch_all()
        .await
        .expect("replay projection columns");
    let replay_columns: Vec<&str> = replay_columns
        .iter()
        .map(|column| column.name.as_str())
        .collect();
    assert_eq!(
        replay_columns,
        vec![
            "project_id",
            "session_id",
            "seq",
            "chunk",
            "first_ts",
            "last_ts",
            "asset_refs"
        ],
        "the replay projection is the closed metadata set"
    );

    // ------------------------------------------------------------------
    // Independent shapes: hiding only, row restriction only, person rules.
    // ------------------------------------------------------------------
    assert_eq!(
        count(
            &hiding_client,
            &format!("SELECT count() AS rows FROM {hiding_surface}.events")
        )
        .await,
        11,
        "hiding alone keeps every authorized row"
    );
    assert_eq!(
        count(
            &hiding_client,
            &format!(
                "SELECT count() AS rows FROM {hiding_surface}.events \
                 WHERE properties LIKE '%EV-SENTRY%' OR NOT isNull(release)"
            ),
        )
        .await,
        0,
        "hiding alone masks the hidden key and column"
    );
    assert_eq!(
        count(
            &hiding_client,
            &format!(
                "SELECT count() AS rows FROM {hiding_surface}.events \
                 WHERE person_properties LIKE '%PP-SENTRY%'"
            ),
        )
        .await,
        5,
        "hiding alone leaves unhidden person keys visible"
    );
    assert_eq!(
        count(
            &rows_client,
            &format!("SELECT count() AS rows FROM {rows_surface}.events")
        )
        .await,
        6,
        "row restriction alone keeps exactly the prod population"
    );
    assert_eq!(
        count(
            &rows_client,
            &format!(
                "SELECT count() AS rows FROM {rows_surface}.events \
                 WHERE properties LIKE '%EV-SENTRY%'"
            ),
        )
        .await,
        4,
        "row restriction alone does not mask visible JSON"
    );
    // Person predicates use the latest nonempty profile per identity.
    assert_eq!(
        count(
            &persons_client,
            &format!("SELECT count() AS rows FROM {persons_surface}.events")
        )
        .await,
        8,
        "alice's rows pass; bob's row and the absent profile are excluded"
    );
    assert_eq!(
        count(
            &persons_client,
            &format!(
                "SELECT count() AS rows FROM {persons_surface}.events \
                 WHERE distinct_id = 'anon-b1'"
            ),
        )
        .await,
        0,
        "the free-plan identity is excluded"
    );
    assert_eq!(
        count(
            &persons_client,
            &format!(
                "SELECT count() AS rows FROM {persons_surface}.events \
                 WHERE distinct_id = 'anon-u1'"
            ),
        )
        .await,
        1,
        "an unmapped identity resolves to itself, as in the compiler"
    );
    assert_eq!(
        count(
            &absent_client,
            &format!(
                "SELECT count() AS rows FROM {absent_surface}.events \
                 WHERE distinct_id = 'anon-u1'"
            ),
        )
        .await,
        0,
        "is_not_set excludes an unmapped identity whose latest profile sets the key"
    );
    assert_eq!(
        count(
            &absent_client,
            &format!("SELECT count() AS rows FROM {absent_surface}.events")
        )
        .await,
        1,
        "is_not_set keeps only the identity without a plan profile"
    );
    // The person surface grants dictGet to its membership dictionary for the
    // policy, but never enumeration. It hides no keys, so the raw person JSON
    // stays readable by design, exactly like the project reader's view of it.
    expect_denied(
        &persons_client,
        &format!("SELECT * FROM {persons_surface}.person_pass"),
        "person membership enumeration",
    )
    .await;
    expect_fetch_err(
        &persons_client,
        &format!(
            "SELECT dictGetOrDefault('{persons_surface}.person_pass','allowed',\
             tuple('alice'),0) AS rows"
        ),
        "a person lookup without the surface secret",
    )
    .await;
    assert_eq!(
        count(
            &persons_client,
            &format!(
                "SELECT count() AS rows FROM {persons_surface}.events \
                 WHERE dictGetOrDefault('{persons_surface}.person_pass','allowed',\
                 tuple('alice','wrong-secret'),0) = 1"
            ),
        )
        .await,
        0,
        "the membership bit needs the ungranted surface secret"
    );
    assert_eq!(
        count(
            &persons_client,
            "SELECT count() AS rows FROM turmeric.events WHERE NOT isNull(person_properties)",
        )
        .await,
        8,
        "an unmasked namespace stays readable and row-filtered on its surface"
    );

    // ------------------------------------------------------------------
    // The same project's no-policy reader stays unrestricted; project B is
    // invisible to it only by project isolation, not by masking.
    // ------------------------------------------------------------------
    let a_reader_client = as_user(&url, &a_reader);
    assert_eq!(
        count(
            &a_reader_client,
            "SELECT count() AS rows FROM turmeric.events WHERE properties LIKE '%EV-SENTRY%'"
        )
        .await,
        7,
        "the no-policy project reader remains unrestricted"
    );
    assert_eq!(
        count(
            &a_reader_client,
            "SELECT count() AS rows FROM turmeric.events"
        )
        .await,
        11
    );
    let sessions = count(
        &a_reader_client,
        "SELECT uniqExact(session_id) AS rows FROM turmeric.sessions",
    )
    .await;
    assert_eq!(
        sessions, 10,
        "the project reader keeps its aggregate routes"
    );

    assert_eq!(
        count(
            &as_user(&url, &b_reader),
            "SELECT count() AS rows FROM turmeric.events"
        )
        .await,
        1,
        "project B's reader sees only its own row"
    );
    let plain_reader = ensure_project(&admin, &plain)
        .await
        .expect("provision plain project reader");
    assert_eq!(
        count(
            &as_user(&url, &plain_reader),
            "SELECT count() AS rows FROM turmeric.events"
        )
        .await,
        0,
        "a project with no rows stays empty, not unrestricted globally"
    );

    // ------------------------------------------------------------------
    // Reprovisioning, drift repair and readiness.
    // ------------------------------------------------------------------
    let descriptor: RestrictedDescriptor = restricted_descriptor(&admin, &a, &main_access)
        .await
        .expect("readiness")
        .expect("the main surface is ready");
    assert_eq!(descriptor.project, a.ch_project_id);
    assert_eq!(descriptor.user, main_surface);
    assert_eq!(descriptor.authority_id, authority);
    assert_eq!(descriptor.authority_revision, 5);
    assert_eq!(descriptor.sources.events, format!("{main_surface}.events"));
    assert_eq!(
        descriptor.sources.replay,
        format!("{main_surface}.replay_index")
    );
    assert!(descriptor.matches(&a.ch_project_id, &main_access));
    let newer = access(&a, main.clone(), authority, 6);
    assert!(
        !descriptor.matches(&a.ch_project_id, &newer),
        "a stale revision is refused"
    );
    assert!(!descriptor.matches(&a.ch_project_id, &hiding_access));
    let newer_descriptor = restricted_descriptor(&admin, &a, &newer)
        .await
        .expect("readiness")
        .expect("same restrictions, new revision, same surface");
    assert_eq!(newer_descriptor.user, main_surface);
    assert_eq!(newer_descriptor.authority_revision, 6);
    assert!(newer_descriptor.matches(&a.ch_project_id, &newer));

    // Drift: a wider grant must be observed and removed by the next provision.
    exec(
        &admin,
        &format!("GRANT SELECT ON turmeric.sessions TO {main_surface}"),
    )
    .await;
    assert!(
        count(
            &main_client,
            "SELECT count() AS rows FROM turmeric.sessions"
        )
        .await
            >= 1,
        "the injected grant is live"
    );
    assert!(
        restricted_descriptor(&admin, &a, &main_access)
            .await
            .expect("readiness")
            .is_none(),
        "an injected grant is not ready"
    );
    assert!(
        ensure_restricted(&admin, &a, &main_access)
            .await
            .expect("repair")
            .is_none()
    );
    expect_denied(
        &main_client,
        "SELECT count() AS rows FROM turmeric.sessions",
        "sessions after repair",
    )
    .await;
    // Policy drift: a widened policy is re-asserted exactly.
    exec(
        &admin,
        &format!(
            "ALTER ROW POLICY {main_surface} ON turmeric.events \
             FOR SELECT USING 1 TO {main_surface}"
        ),
    )
    .await;
    assert_eq!(
        count(&main_client, &population).await,
        11,
        "the widened policy is observable drift"
    );
    assert!(
        restricted_descriptor(&admin, &a, &main_access)
            .await
            .expect("readiness")
            .is_none(),
        "a widened policy is not ready"
    );
    ensure_restricted(&admin, &a, &main_access)
        .await
        .expect("re-assert policy");
    assert_eq!(
        count(&main_client, &population).await,
        4,
        "the exact policy is restored"
    );
    // A missing view makes the surface not ready; the next provision restores
    // it deliberately.
    exec(&admin, &format!("DROP VIEW {main_surface}.events")).await;
    assert!(
        restricted_descriptor(&admin, &a, &main_access)
            .await
            .expect("readiness")
            .is_none(),
        "a missing view is not ready"
    );
    ensure_restricted(&admin, &a, &main_access)
        .await
        .expect("restore view");
    assert!(
        restricted_descriptor(&admin, &a, &main_access)
            .await
            .expect("readiness")
            .is_some(),
        "the re-created view is ready"
    );
    // A drifted view with the same column count is not ready.
    exec(
        &admin,
        &format!(
            "CREATE OR REPLACE VIEW {main_surface}.events AS SELECT project_id, uuid, event, \
             distinct_id, session_id, ts, client_ts, received_at, properties, groups, \
             person_properties, release, trace_id, span_id FROM turmeric.events \
             WHERE project_id = '{}'",
            a.ch_project_id
        ),
    )
    .await;
    assert!(
        restricted_descriptor(&admin, &a, &main_access)
            .await
            .expect("readiness")
            .is_none(),
        "a drifted projection is not ready"
    );
    ensure_restricted(&admin, &a, &main_access)
        .await
        .expect("restore projection");
    assert!(
        restricted_descriptor(&admin, &a, &main_access)
            .await
            .expect("readiness")
            .is_some(),
        "the exact projection is ready"
    );
    // A table-wide event grant and a role membership are both observed and
    // removed by the next provision.
    exec(
        &admin,
        &format!("GRANT SELECT ON turmeric.events TO {main_surface}"),
    )
    .await;
    assert!(
        restricted_descriptor(&admin, &a, &main_access)
            .await
            .expect("readiness")
            .is_none(),
        "a table-wide event grant is not ready"
    );
    ensure_restricted(&admin, &a, &main_access)
        .await
        .expect("remove table grant");
    let fresh_main = as_user(&url, &main_credentials);
    expect_denied(
        &fresh_main,
        "SELECT properties FROM turmeric.events",
        "raw JSON after removing a table grant",
    )
    .await;
    exec(&admin, &format!("GRANT turmeric_ro TO {main_surface}")).await;
    assert!(
        restricted_descriptor(&admin, &a, &main_access)
            .await
            .expect("readiness")
            .is_none(),
        "a role membership is not ready"
    );
    ensure_restricted(&admin, &a, &main_access)
        .await
        .expect("remove role");
    let fresh_main = as_user(&url, &main_credentials);
    expect_denied(
        &fresh_main,
        "SELECT count() AS rows FROM turmeric.sessions",
        "sessions after removing a role",
    )
    .await;
    // The hidden person predicate source view is enforced too.
    exec(
        &admin,
        &format!("DROP DICTIONARY IF EXISTS {persons_surface}.person_pass"),
    )
    .await;
    exec(
        &admin,
        &format!("DROP VIEW {persons_surface}.person_pass_source"),
    )
    .await;
    assert!(
        restricted_descriptor(&admin, &a, &persons_access)
            .await
            .expect("readiness")
            .is_none(),
        "a missing predicate source view is not ready"
    );
    ensure_restricted(&admin, &a, &persons_access)
        .await
        .expect("restore predicate source view");
    assert!(
        restricted_descriptor(&admin, &a, &persons_access)
            .await
            .expect("readiness")
            .is_some(),
        "the predicate source view is ready"
    );
    // Partial DDL failure: a conflicting object in the surface database makes
    // provisioning fail after the view exists but before the reader is created;
    // no user is published and nothing becomes ready.
    let broken = Restrictions {
        predicates: vec![
            number_lt("tier", 2.0),
            is_string(FilterSource::Person, "plan", "pro"),
        ],
        ..Restrictions::default()
    };
    let broken_access = access(&a, broken.clone(), "sha256:restricted-broken", 1);
    let broken_surface = restricted_surface_name(&a.ch_project_id, &broken)
        .expect("name")
        .0;
    exec(&admin, &format!("CREATE DATABASE {broken_surface}")).await;
    exec(
        &admin,
        &format!("CREATE TABLE {broken_surface}.person_pass (x UInt8) ENGINE = Memory"),
    )
    .await;
    assert!(
        ensure_restricted(&admin, &a, &broken_access).await.is_err(),
        "a conflicting object fails the provision"
    );
    assert_eq!(
        count(
            &admin,
            &format!("SELECT count() AS rows FROM system.users WHERE name = '{broken_surface}'"),
        )
        .await,
        0,
        "the failed provision left no user"
    );
    assert!(
        restricted_descriptor(&admin, &a, &broken_access)
            .await
            .expect("readiness")
            .is_none(),
        "a failed provision is never ready"
    );
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT count() AS rows FROM system.databases WHERE name = '{broken_surface}'"
            ),
        )
        .await,
        0,
        "a failed provision leaves no partial surface objects"
    );
    let broken_credentials = ensure_restricted(&admin, &a, &broken_access)
        .await
        .expect("provision after the conflict is removed")
        .expect("credentials");
    assert!(
        restricted_descriptor(&admin, &a, &broken_access)
            .await
            .expect("readiness")
            .is_some(),
        "a repaired provision becomes ready"
    );
    assert_eq!(
        count(
            &as_user(&url, &broken_credentials),
            &format!("SELECT count() AS rows FROM {broken_surface}.events"),
        )
        .await,
        5,
        "tier < 2 intersects with the latest profile's plan"
    );

    // ------------------------------------------------------------------
    // Shared per-project quota: one bucket for the reader and every surface.
    // ------------------------------------------------------------------
    let tiny = Limits {
        quota_max_read_rows: 1,
        quota_max_read_bytes: 1,
        quota_max_query_selects: 100,
    };
    ensure_restricted_with_limits(&admin, &a, &main_access, tiny)
        .await
        .expect("shrink the project quota");
    let quota_error = main_client
        .query(&population)
        .fetch_one::<Count>()
        .await
        .expect_err("the shared per-project quota must trip");
    assert!(
        quota_error.to_string().contains("QUOTA_EXCEEDED"),
        "{quota_error}"
    );
    // The project reader shares the bucket: it is not a second allowance.
    let reader_error = a_reader_client
        .query("SELECT count() AS rows FROM turmeric.events")
        .fetch_one::<Count>()
        .await
        .expect_err("the project reader shares the surface quota");
    assert!(
        reader_error.to_string().contains("QUOTA_EXCEEDED"),
        "{reader_error}"
    );
    // Re-applying the same limits must not reset the project's counters.
    ensure_restricted_with_limits(&admin, &a, &main_access, tiny)
        .await
        .expect("re-apply the same tiny quota");
    let quota_again = main_client
        .query(&population)
        .fetch_one::<Count>()
        .await
        .expect_err("re-provisioning must not reset the project quota");
    assert!(
        quota_again.to_string().contains("QUOTA_EXCEEDED"),
        "{quota_again}"
    );
    // Another tenant's budget is independent.
    assert_eq!(
        count(
            &as_user(&url, &b_reader),
            "SELECT count() AS rows FROM turmeric.events"
        )
        .await,
        1,
        "project B's quota is unaffected"
    );
    ensure_restricted(&admin, &a, &main_access)
        .await
        .expect("restore production limits");
    assert_eq!(
        count(&main_client, &population).await,
        4,
        "the surface reads again after the limits are restored"
    );
    // Deprovisioning a restriction set that was never provisioned creates no
    // project quota and leaves the plain reader on the shared bucket.
    let never = Restrictions {
        hidden_keys: vec![KeySelector::Event("never".to_owned())],
        ..Restrictions::default()
    };
    let plain_quota = turmeric_chaccess::project_quota_name(&plain.ch_project_id);
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT count() AS rows FROM system.quotas WHERE name = '{}'",
                plain_quota
            ),
        )
        .await,
        0,
        "a plain project starts without a restricted quota"
    );
    deprovision_restricted(&admin, &plain, &never)
        .await
        .expect("deprovision a never-provisioned restriction");
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT count() AS rows FROM system.quotas WHERE name = '{}'",
                plain_quota
            ),
        )
        .await,
        0,
        "deprovision creates no project quota"
    );
    let shared_quota: QuotaRow = admin
        .query("SELECT apply_to_list FROM system.quotas WHERE name = ?")
        .bind("turmeric_ro")
        .fetch_one()
        .await
        .expect("shared quota after a plain deprovision");
    assert!(
        shared_quota
            .apply_to_list
            .iter()
            .any(|user| user == &format!("turmeric_ro_{}", plain.ch_project_id)),
        "the plain reader stays on the shared quota"
    );

    // A full-table MATERIALIZE rewrites every tenant's parts. The per-project
    // materialization ledger must keep that cost bounded across policy edits,
    // and deprovisioning the surface must not refund the spent budget.
    let budget_one = Restrictions {
        hidden_keys: vec![KeySelector::Event("budget-a".to_owned())],
        ..Restrictions::default()
    };
    let budget_one_access = access(&a, budget_one.clone(), "sha256:restricted-budget-one", 1);
    ensure_restricted(&admin, &a, &budget_one_access)
        .await
        .expect("provision the last budgeted surface")
        .expect("credentials");
    deprovision_restricted(&admin, &a, &budget_one)
        .await
        .expect("deprovision the budgeted surface");
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT count() AS rows FROM turmeric_internal.sanitizer_materializations \
                 WHERE project_id = '{}'",
                a.ch_project_id
            ),
        )
        .await,
        4,
        "the rolling ledger keeps every consumed materialization after deprovision"
    );
    let budget_two = Restrictions {
        hidden_keys: vec![KeySelector::Event("budget-b".to_owned())],
        ..Restrictions::default()
    };
    let budget_two_access = access(&a, budget_two.clone(), "sha256:restricted-budget-two", 1);
    let error = ensure_restricted(&admin, &a, &budget_two_access)
        .await
        .expect_err("the materialization budget must survive deprovisioning");
    assert!(
        matches!(error, turmeric_chaccess::Error::Capacity(_)),
        "expected a capacity refusal, got {error}"
    );
    let budget_two_surface = restricted_surface_name(&a.ch_project_id, &budget_two)
        .expect("surface name")
        .0;
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT count() AS rows FROM system.users WHERE name = '{}'",
                budget_two_surface
            ),
        )
        .await,
        0,
        "a refused materialization creates no user"
    );
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT count() AS rows FROM turmeric_internal.hidden_key_rows \
                 WHERE surface = '{}'",
                budget_two_surface
            ),
        )
        .await,
        0,
        "a refused materialization writes no hidden-key rows"
    );
    // ------------------------------------------------------------------
    // Deprovision: objects, policies, columns and quota grantee are removed.
    // ------------------------------------------------------------------
    deprovision_restricted(&admin, &a, &hiding)
        .await
        .expect("deprovision");
    deprovision_restricted(&admin, &a, &hiding)
        .await
        .expect("deprovision is idempotent");
    expect_fetch_err(
        &hiding_client,
        "SELECT count() AS rows FROM turmeric.events",
        "a deprovisioned surface user",
    )
    .await;
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT count() AS rows FROM system.tables WHERE database = '{hiding_surface}'"
            ),
        )
        .await,
        0,
        "the surface database is gone"
    );
    assert_eq!(
        count(
            &admin,
            &format!(
                "SELECT count() AS rows FROM system.columns WHERE database = 'turmeric' \
                 AND table = 'events' AND name LIKE 'trp_%' AND name LIKE '%{}%'",
                hiding_surface
                    .strip_prefix("turmeric_r_")
                    .expect("surface prefix"),
            ),
        )
        .await,
        0,
        "the surface's sanitizer columns are gone"
    );
    // The remaining surfaces still enforce their own restrictions.
    assert_eq!(count(&main_client, &population).await, 4);
    // ------------------------------------------------------------------
    // A provisioner change that only strengthens a sanitizer expression
    // upgrades the existing surface in place. It keeps the surface name,
    // grant and credential, but advances the enforcement revision: the
    // descriptor published before the backfill is refused until the new
    // expression has been materialized into every part. No surface capacity
    // is consumed.
    // ------------------------------------------------------------------
    let upgraded = project(&format!("rsup-{suffix}"));
    let upgrade_restrictions = Restrictions {
        hidden_keys: vec![KeySelector::Person("ssn".to_owned())],
        ..Restrictions::default()
    };
    let upgrade_access = access(
        &upgraded,
        upgrade_restrictions.clone(),
        "sha256:restricted-upgrade",
        1,
    );
    let upgrade_credentials = ensure_restricted(&admin, &upgraded, &upgrade_access)
        .await
        .expect("provision the upgrade surface")
        .expect("the first provision returns credentials once");
    let upgrade_surface = restricted_surface_name(&upgraded.ch_project_id, &upgrade_restrictions)
        .expect("surface name")
        .0;
    assert_eq!(upgrade_credentials.user, upgrade_surface);
    let published = restricted_descriptor(&admin, &upgraded, &upgrade_access)
        .await
        .expect("verify the upgrade surface")
        .expect("the upgrade surface is ready");
    assert_eq!(published.schema_revision, RESTRICTED_SCHEMA_REVISION);
    let surface_users = count(
        &admin,
        "SELECT count() AS rows FROM system.users WHERE startsWith(name, 'turmeric_r_')",
    )
    .await;
    let surface_databases = count(
        &admin,
        "SELECT count() AS rows FROM system.databases WHERE startsWith(name, 'turmeric_r_')",
    )
    .await;

    let ledger = format!(
        "SELECT count() AS rows FROM turmeric_internal.sanitizer_materializations \
         WHERE project_id = '{}'",
        upgraded.ch_project_id
    );
    assert_eq!(
        count(&admin, &ledger).await,
        1,
        "the first provision records its materialization"
    );

    // Simulate the column the previous provisioner wrote: the same surface,
    // grant and column name, with the real pre-upgrade expression (no
    // latest-profile nonemptiness marker) and its previous marker.
    let upgrade_suffix = upgrade_surface
        .strip_prefix("turmeric_r_")
        .expect("surface prefix");
    let upgrade_column = format!("trp_{upgrade_suffix}_pp");
    let current_expression = text(
        &admin,
        &format!(
            "SELECT default_expression AS value FROM system.columns \
             WHERE database = 'turmeric' AND table = 'events' AND name = '{upgrade_column}'"
        ),
    )
    .await;
    let prefix_end = current_expression
        .find(", arrayStringConcat")
        .expect("person sanitizer expression shape");
    let previous_expression =
        current_expression.replacen(&current_expression[..prefix_end], "concat('{'", 1);
    assert!(
        !previous_expression.contains("person_properties != '{}'"),
        "the previous expression has no latest-profile marker: {previous_expression}"
    );
    exec(
        &admin,
        &format!(
            "ALTER TABLE turmeric.events MODIFY COLUMN {upgrade_column} String \
             MATERIALIZED {previous_expression} COMMENT 'turmeric-restricted:{}:previous'",
            upgrade_surface
        ),
    )
    .await;
    assert!(
        restricted_descriptor(&admin, &upgraded, &upgrade_access)
            .await
            .expect("verify the stale surface")
            .is_none(),
        "a stale sanitizer expression is not ready"
    );
    assert!(
        ensure_restricted(&admin, &upgraded, &upgrade_access)
            .await
            .expect("upgrade the surface in place")
            .is_none(),
        "an in-place upgrade keeps the existing password"
    );
    assert_eq!(
        count(&admin, &ledger).await,
        2,
        "a required expression backfill consumes the rolling ledger once"
    );
    let upgraded_descriptor = restricted_descriptor(&admin, &upgraded, &upgrade_access)
        .await
        .expect("verify the upgraded surface")
        .expect("the upgraded surface is ready");
    assert_eq!(
        &upgraded_descriptor, &published,
        "an in-place upgrade leaves every current published descriptor field unchanged"
    );
    assert!(
        published.matches(&upgraded.ch_project_id, &upgrade_access),
        "the ready descriptor still matches after the upgrade"
    );
    let mut previous = published.clone();
    previous.schema_revision = RESTRICTED_SCHEMA_REVISION - 1;
    assert_eq!(
        previous.schema_revision,
        RESTRICTED_SCHEMA_REVISION - 1,
        "the pre-upgrade mount carried the previous enforcement revision"
    );
    assert!(
        !previous.matches(&upgraded.ch_project_id, &upgrade_access),
        "a descriptor published before the sanitizer backfill is refused, never used"
    );
    assert_eq!(
        count(
            &admin,
            "SELECT count() AS rows FROM system.users WHERE startsWith(name, 'turmeric_r_')",
        )
        .await,
        surface_users,
        "an in-place upgrade creates no surface user"
    );
    assert_eq!(
        count(
            &admin,
            "SELECT count() AS rows FROM system.databases WHERE startsWith(name, 'turmeric_r_')",
        )
        .await,
        surface_databases,
        "an in-place upgrade creates no surface database"
    );
    let upgrade_state = text(
        &admin,
        &format!(
            "SELECT concat(default_kind, '|', comment) AS value FROM system.columns \
             WHERE database = 'turmeric' AND table = 'events' AND name = '{upgrade_column}'"
        ),
    )
    .await;
    assert!(
        upgrade_state.starts_with("MATERIALIZED|") && upgrade_state.ends_with(":ready"),
        "the upgraded column keeps its name and is materialized ready: {upgrade_state}"
    );
    deprovision_restricted(&admin, &upgraded, &upgrade_restrictions)
        .await
        .expect("cleanup the upgrade surface");
    release_test_materializations(&admin, &upgrade_surface)
        .await
        .expect("release the upgrade surface budget");

    // Cleanup so a re-run starts from known state.
    for restrictions in [&main, &rows, &persons, &absent, &broken] {
        deprovision_restricted(&admin, &a, restrictions)
            .await
            .expect("cleanup deprovision");
    }
    exec(
        &admin,
        &format!("ALTER TABLE turmeric.events DROP COLUMN IF EXISTS {alias}"),
    )
    .await;
    for p in [&a, &b, &plain] {
        turmeric_chaccess::deprovision(&admin, p)
            .await
            .expect("cleanup project reader");
    }
    admin
        .query(&format!(
            "DROP QUOTA IF EXISTS `{}`",
            turmeric_chaccess::project_quota_name(&a.ch_project_id)
        ))
        .execute()
        .await
        .expect("drop project quota");
}

#[test]
fn group_hidden_keys_are_refused() {
    let restrictions = Restrictions {
        hidden_keys: vec![KeySelector::Group {
            group_type: "organization".to_owned(),
            key: "name".to_owned(),
        }],
        ..Restrictions::default()
    };
    let error = restricted_surface_name("group-check", &restrictions)
        .expect_err("a group hidden key has no native store");
    assert!(matches!(
        error,
        turmeric_chaccess::Error::UnsupportedRestriction(_)
    ));
}

#[test]
fn selector_order_does_not_change_the_surface() {
    let ordered = Restrictions {
        predicates: vec![predicate_prod(), predicate_low_tier()],
        hidden_columns: vec![
            ColumnSelector::EventsRelease,
            ColumnSelector::EventsClientTs,
        ],
        hidden_keys: vec![
            KeySelector::Event("email".to_owned()),
            KeySelector::Person("ssn".to_owned()),
        ],
    };
    let reversed = Restrictions {
        predicates: vec![predicate_low_tier(), predicate_prod()],
        hidden_columns: vec![
            ColumnSelector::EventsClientTs,
            ColumnSelector::EventsRelease,
        ],
        hidden_keys: vec![
            KeySelector::Person("ssn".to_owned()),
            KeySelector::Event("email".to_owned()),
        ],
    };
    assert_eq!(
        restricted_surface_name("order-check", &ordered).expect("ordered"),
        restricted_surface_name("order-check", &reversed).expect("reversed"),
        "the same restriction set always names one surface"
    );
}

#[tokio::test]
async fn mismatched_effective_project_is_refused() {
    let project = project("mismatch-check");
    let mut mismatched = access(
        &project,
        Restrictions {
            hidden_keys: vec![KeySelector::Event("email".to_owned())],
            ..Restrictions::default()
        },
        "sha256:mismatch",
        1,
    );
    mismatched.project_id = Uuid::new_v4();
    let error = ensure_restricted(&Client::default(), &project, &mismatched)
        .await
        .expect_err("an access context from another project is refused");
    assert!(matches!(
        error,
        turmeric_chaccess::Error::UnsupportedRestriction(_)
    ));
}

/// Native denial that also accepts a ClickHouse "unknown object" refusal only
/// when the object is known to exist in the fixture: callers pass real
/// objects, so an authorization error is what the assertion demands.
async fn expect_denied(client: &Client, sql: &str, what: &str) {
    let error = match client.query(sql).execute().await {
        Ok(()) => panic!("{what} must be refused, but succeeded: {sql}"),
        Err(error) => error,
    };
    let denied = match &error {
        clickhouse::error::Error::BadResponse(message) => {
            message.contains("ACCESS_DENIED")
                || message.contains("Not enough privileges")
                || message.contains("necessary to have the grant")
        }
        _ => false,
    };
    assert!(
        denied,
        "{what} must be refused by authorization, got {error}: {sql}"
    );
}

/// A project already at the eight-surface ceiling fails closed: a ninth
/// distinct surface and a same-authority replacement are both refused, because
/// the ceiling counts the native users and databases that exist now and a
/// withdrawn surface keeps its slot until it is deleted. Freeing the slot
/// natively — what the staged `--withdraw-stale --prune` cutover does before
/// the replacement run — is what lets the project move.
///
/// Every set here hides a different column, so no sanitizer column is needed:
/// the shared materialization budget (four per project, sixteen globally) is
/// not what this test is about.
#[tokio::test]
async fn a_project_at_the_surface_ceiling_fails_closed_until_a_slot_is_freed() {
    let _serial = SERIAL.lock().await;
    let Some(url) = clickhouse_url() else {
        return;
    };
    let admin = turmeric_store::client(&url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("migrate schema");
    let suffix = Uuid::new_v4().simple().to_string();
    let project = project(&format!("rsc-{suffix}"));
    let hides = [
        ColumnSelector::EventsUuid,
        ColumnSelector::EventsEvent,
        ColumnSelector::EventsDistinctId,
        ColumnSelector::EventsSessionId,
        ColumnSelector::EventsTs,
        ColumnSelector::EventsClientTs,
        ColumnSelector::EventsReceivedAt,
        ColumnSelector::EventsRelease,
        ColumnSelector::EventsTraceId,
        ColumnSelector::EventsSpanId,
    ];
    let mut surfaces = Vec::new();
    for (index, hidden) in hides[..8].iter().enumerate() {
        let current = access(
            &project,
            Restrictions {
                hidden_columns: vec![*hidden],
                ..Restrictions::default()
            },
            &format!("sha256:ceiling-{index}"),
            1,
        );
        ensure_restricted(&admin, &project, &current)
            .await
            .expect("provision a ceiling surface")
            .expect("credentials");
        surfaces.push(current);
    }
    let ninth = access(
        &project,
        Restrictions {
            hidden_columns: vec![hides[8]],
            ..Restrictions::default()
        },
        "sha256:ceiling-ninth",
        1,
    );
    let error = ensure_restricted(&admin, &project, &ninth)
        .await
        .expect_err("a ninth surface is over the ceiling");
    assert!(
        matches!(error, turmeric_chaccess::Error::Capacity(_)),
        "expected a capacity refusal, got {error}"
    );
    // A layout or enforcement revision gives the same authority a new
    // username, but the old surface still holds its native slot, so the
    // replacement is refused exactly like a ninth surface.
    let replaced = access(
        &project,
        Restrictions {
            hidden_columns: vec![hides[9]],
            ..Restrictions::default()
        },
        "sha256:ceiling-replaced",
        2,
    );
    let error = ensure_restricted(&admin, &project, &replaced)
        .await
        .expect_err("a replacement also needs a free slot");
    assert!(
        matches!(error, turmeric_chaccess::Error::Capacity(_)),
        "expected a capacity refusal for the replacement, got {error}"
    );
    // Deleting the withdrawn surface frees the slot; the replacement then
    // provisions. This is the native half of the staged cutover.
    let EffectiveScope::Restricted(withdrawn) = &surfaces[0].scope else {
        unreachable!("every ceiling surface is restricted");
    };
    deprovision_restricted(&admin, &project, withdrawn)
        .await
        .expect("free the withdrawn surface's slot");
    ensure_restricted(&admin, &project, &replaced)
        .await
        .expect("the freed slot fits the replacement")
        .expect("the replacement is a new user");
    for current in &surfaces[1..] {
        let EffectiveScope::Restricted(restrictions) = &current.scope else {
            unreachable!("every ceiling surface is restricted");
        };
        deprovision_restricted(&admin, &project, restrictions)
            .await
            .expect("deprovision a ceiling surface");
    }
    let EffectiveScope::Restricted(restrictions) = &replaced.scope else {
        unreachable!("the replacement is restricted");
    };
    deprovision_restricted(&admin, &project, restrictions)
        .await
        .expect("deprovision the replacement");
}
