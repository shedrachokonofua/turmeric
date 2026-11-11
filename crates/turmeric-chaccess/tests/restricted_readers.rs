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
    Credentials, Limits, RestrictedDescriptor, deprovision_restricted, ensure_project,
    ensure_restricted, ensure_restricted_with_limits, restricted_descriptor,
    restricted_surface_name,
};
use turmeric_control::Project;
use turmeric_query::{
    AccessSubject, Authority, ColumnSelector, EffectiveAccess, EffectiveScope, FilterOperator,
    FilterSource, FilterValue, KeySelector, PropertyFilter, Restrictions,
};
use uuid::Uuid;

mod support;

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

/// A statement that must fail: an authorization denial, a readonly refusal or a
/// parser refusal all count, because the value of the check is that the route
/// is unreachable, never that a particular error code appears.
async fn expect_err(client: &Client, sql: &str, what: &str) {
    let result = client.query(sql).execute().await;
    assert!(result.is_err(), "{what} must fail, but succeeded: {sql}");
}

async fn expect_fetch_err(client: &Client, sql: &str, what: &str) {
    let result = client.query(sql).fetch_one::<Count>().await;
    assert!(result.is_err(), "{what} must fail, but succeeded: {sql}");
}

/// A catalogue or filtered route may be refused or return zero rows; a row is
/// the failure.
async fn assert_no_rows(client: &Client, sql: &str, what: &str) {
    match client.query(sql).fetch_one::<Count>().await {
        Err(_) => {}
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
            KeySelector::Person("ssn".to_owned()),
        ],
    }
}

#[tokio::test]
async fn restricted_readers() {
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
                properties: serde_json::json!({"env": "prod", "tier": 2, "email": "EV-SENTRY-1"}),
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
    let b_reader = ensure_project(&admin, &b)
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
    expect_fetch_err(
        &main_client,
        &format!(
            "WITH (SELECT throwIf(toUnixTimestamp64Milli(now64(3)) > 0, 'lease expired')) \
             AS lease_guard SELECT count() AS rows FROM (SELECT uuid FROM {surface_events}) WHERE lease_guard = 0"
        ),
        "an expired lease guard",
    )
    .await;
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
            "SELECT count() AS rows FROM turmeric.replay_index",
            "replay index",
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
        (
            "SELECT count() AS rows FROM remote('127.0.0.1', turmeric.events)",
            "remote()",
        ),
        (
            "SELECT count() AS rows FROM url('http://127.0.0.1:8123/', CSV, 'x UInt8')",
            "url()",
        ),
        (
            "SELECT count() AS rows FROM file('/tmp/x', CSV, 'x UInt8')",
            "file()",
        ),
        (
            "SELECT count() AS rows FROM s3('http://127.0.0.1:9002/turmeric-ci/k', 'CSV', 'x UInt8')",
            "s3()",
        ),
        (
            "SELECT count() AS rows FROM postgresql('127.0.0.1:5432', 'turmeric', 't', 'u', 'p')",
            "postgresql()",
        ),
    ] {
        expect_denied(&main_client, sql, what).await;
    }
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
            "events",
            "lookup_rows",
            "lookup_tables",
            "property_rules",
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

    // ------------------------------------------------------------------
    // Independent shapes: hiding only, row restriction only, person rules.
    // ------------------------------------------------------------------
    assert_eq!(
        count(
            &hiding_client,
            &format!("SELECT count() AS rows FROM {hiding_surface}.events")
        )
        .await,
        9,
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
        7,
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
    assert_eq!(
        count(
            &persons_client,
            "SELECT count() AS rows FROM turmeric.events WHERE NOT isNull(person_properties)",
        )
        .await,
        7,
        "an unmasked namespace stays readable and row-filtered on its surface"
    );

    // ------------------------------------------------------------------
    // The same project's no-policy reader stays unrestricted; project B is
    // invisible to it only by project isolation, not by masking.
    // ------------------------------------------------------------------
    let a_reader = ensure_project(&admin, &a)
        .await
        .expect("provision project A reader");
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
        9
    );
    let sessions = count(
        &a_reader_client,
        "SELECT uniqExact(session_id) AS rows FROM turmeric.sessions",
    )
    .await;
    assert_eq!(
        sessions, 8,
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
        9,
        "the widened policy is observable drift"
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
    exec(&admin, &format!("DROP DATABASE {broken_surface}")).await;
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
        4,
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
