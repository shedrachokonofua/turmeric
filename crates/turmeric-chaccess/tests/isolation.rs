//! Cross-tenant isolation suite (spec §22): the row-policy claim is a test,
//! not an assumption. Two projects are seeded with known rows in every
//! `turmeric.*` table, provisioned with `turmeric-chaccess`, and then read
//! back as each project's own ClickHouse user.
//!
//! Skips unless `TURMERIC_CLICKHOUSE_URL` and `TURMERIC_DATABASE_URL` are set;
//! `TURMERIC_REQUIRE_SERVICES=1` turns a missing service into a failure. One
//! sequential test owns the whole
//! suite: the quota variant temporarily shrinks the shared `turmeric_ro`
//! quota, so no case may run concurrently against it.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use clickhouse::Client;
use serde::Deserialize;
use turmeric_chaccess::{Credentials, Limits};
use turmeric_control::Project;
use turmeric_protocol::ingested::{
    IngestedAttribution, IngestedBatch, IngestedErrorRecord, IngestedErrors, IngestedEvent,
    IngestedNetwork, IngestedNetworkRecord, IngestedTiming, IngestedVitalRecord, IngestedVitals,
};
use turmeric_protocol::replay_index::{IngestedReplayIndex, ReplayChunk};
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
        version: 1,
        managed_by: None,
        created_at: Utc::now(),
    }
}

fn ts() -> DateTime<Utc> {
    "2026-10-20T12:00:00.000Z".parse().expect("timestamp")
}

fn token() -> String {
    format!("chaccess-{}", Uuid::new_v4().simple())
}

/// Inserts one row per channel for `project_id`, session `sess-<label>`, and
/// one materialized-view source row per sessions aggregate path. The store's
/// own channel inserts fire the events/network/errors/vitals/replay material-
/// ized views, so `sessions` gains rows through the production paths.
async fn seed(admin: &Client, project_id: &str, label: &str) {
    let t = ts();
    let session = format!("sess-{label}");
    let batch = IngestedBatch {
        batch_id: format!("b-{label}"),
        project_id: project_id.into(),
        received_at: t,
        sent_at: t,
        skew_ms: 0,
        attempt: 1,
        token_session_id: session.clone(),
        token_user: None,
        events: vec![IngestedEvent {
            uuid: Uuid::new_v4(),
            event: "$pageview".into(),
            distinct_id: "anon-1".into(),
            session_id: session.clone(),
            client_ts: t,
            ts: t,
            properties: serde_json::json!({"$current_url": "https://app.test/"})
                .as_object()
                .expect("object")
                .clone(),
            groups: BTreeMap::new(),
            release: "1.0.0".into(),
            trace_id: String::new(),
            span_id: String::new(),
        }],
    };
    turmeric_store::insert_batch(admin, &batch, &token(), DAYS)
        .await
        .expect("insert events");

    let network = IngestedNetwork {
        batch_id: format!("b-{label}"),
        project_id: project_id.into(),
        received_at: t,
        sent_at: t,
        skew_ms: 0,
        attempt: 1,
        token_session_id: session.clone(),
        token_user: None,
        records: vec![IngestedNetworkRecord {
            interaction_id: String::new(),
            uuid: Uuid::new_v4(),
            distinct_id: "anon-1".into(),
            session_id: session.clone(),
            client_ts: t,
            ts: t,
            method: "GET".into(),
            url: "https://app.test/api".into(),
            status: Some(200),
            initiator: "fetch".into(),
            start: 0.0,
            duration: 1.0,
            timing: IngestedTiming {
                dns: None,
                connect: None,
                tls: None,
                request: None,
                response: None,
            },
            request_headers: BTreeMap::new(),
            response_headers: BTreeMap::new(),
            request_body: None,
            response_body: None,
            trace_id: String::new(),
            span_id: String::new(),
            error: None,
        }],
    };
    turmeric_store::capture::insert_network(admin, &network, &token(), DAYS)
        .await
        .expect("insert network");

    let errors = IngestedErrors {
        batch_id: format!("b-{label}"),
        project_id: project_id.into(),
        received_at: t,
        sent_at: t,
        skew_ms: 0,
        attempt: 1,
        token_session_id: session.clone(),
        token_user: None,
        records: vec![IngestedErrorRecord {
            interaction_id: String::new(),
            uuid: Uuid::new_v4(),
            distinct_id: "anon-1".into(),
            session_id: session.clone(),
            client_ts: t,
            ts: t,
            kind: "exception".into(),
            level: Some("error".into()),
            count: 1,
            message: "boom".into(),
            type_name: "Error".into(),
            stack: Vec::new(),
            args: Vec::new(),
            url: "https://app.test/".into(),
            release: "1.0.0".into(),
        }],
    };
    let mut symbolicator = turmeric_symbolicate::Symbolicator::new(
        turmeric_symbolicate::DEFAULT_CACHE_BYTES,
        turmeric_telemetry::Metrics::in_memory(),
    );
    let mut artifacts = turmeric_store::symbolicate::StoredMaps::new(None);
    turmeric_store::capture::insert_errors(
        admin,
        &errors,
        &token(),
        DAYS,
        &mut symbolicator,
        &mut artifacts,
    )
    .await
    .expect("insert errors");

    let vitals = IngestedVitals {
        batch_id: format!("b-{label}"),
        project_id: project_id.into(),
        received_at: t,
        sent_at: t,
        skew_ms: 0,
        attempt: 1,
        token_session_id: session.clone(),
        token_user: None,
        records: vec![IngestedVitalRecord {
            uuid: Uuid::new_v4(),
            distinct_id: "anon-1".into(),
            session_id: session.clone(),
            client_ts: t,
            ts: t,
            name: "lcp".into(),
            value: 1200.0,
            rating: Some("good".into()),
            navigation_type: None,
            attribution: IngestedAttribution {
                input_delay: None,
                processing_duration: None,
                presentation_delay: None,
                interaction_target: None,
                time_to_first_byte: None,
                resource_load_delay: None,
                resource_load_duration: None,
                element_render_delay: None,
                element: None,
                resource_url: None,
                largest_shift_target: None,
                largest_shift_value: None,
                load_state: None,
                dns_duration: None,
                connection_duration: None,
                request_duration: None,
                waiting_duration: None,
                cache_duration: None,
            },
            loaf_scripts: Vec::new(),
            profile: None,
            url: String::new(),
            release: String::new(),
        }],
    };
    turmeric_store::capture::insert_vitals(admin, &vitals, &token(), DAYS)
        .await
        .expect("insert vitals");

    let replay = IngestedReplayIndex {
        project_id: project_id.into(),
        records: vec![ReplayChunk {
            session_id: session.clone(),
            distinct_id: String::new(),
            seq: 0,
            object_key: format!("replay/{project_id}/{session}/0"),
            first_ts: t,
            last_ts: t,
            bytes: 10,
            bytes_stored: 10,
            raw_bytes: 10,
            asset_refs: Vec::new(),
            key_ref: "k1".into(),
            received_at: t,
        }],
    };
    turmeric_store::capture::insert_replay(admin, &replay, &token(), DAYS)
        .await
        .expect("insert replay index");
}

#[derive(Debug, clickhouse::Row, Deserialize)]
struct Count {
    rows: u64,
}

#[derive(Debug, clickhouse::Row, Deserialize)]
struct DictionaryValue {
    value: String,
}

async fn count(client: &Client, sql: &str) -> u64 {
    client
        .query(sql)
        .fetch_one::<Count>()
        .await
        .unwrap_or_else(|e| panic!("count query {sql:?} failed: {e}"))
        .rows
}

/// Asserts a query fails (access denied, quota, read-only, ...). The exact
/// code varies by statement; a success is the failure this helper exists for.
async fn expect_err(client: &Client, sql: &str, what: &str) {
    let result = client.query(sql).execute().await;
    assert!(result.is_err(), "{what} must fail, but succeeded: {sql}");
}
async fn expect_fetch_err(client: &Client, sql: &str, what: &str) {
    let result = client.query(sql).fetch_one::<Count>().await;
    assert!(result.is_err(), "{what} must fail, but succeeded: {sql}");
}

/// Asserts ClickHouse refuses the dictionary read with an authorization error.
async fn expect_access_denied(client: &Client, sql: &str, what: &str) {
    let err = client
        .query(sql)
        .fetch_one::<DictionaryValue>()
        .await
        .expect_err(what);
    let denied = match &err {
        clickhouse::error::Error::BadResponse(message) => message.contains("ACCESS_DENIED"),
        _ => false,
    };
    assert!(denied, "{what} must be refused by authorization, got {err}");
}

fn as_user(url: &str, credentials: &Credentials) -> Client {
    Client::default()
        .with_url(url)
        .with_user(&credentials.user)
        .with_password(&credentials.password)
}

#[tokio::test]
async fn per_project_users_see_only_their_own_rows() {
    let Some(url) = clickhouse_url() else { return };
    let admin = turmeric_store::client(&url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("migrate schema");

    let suffix = Uuid::new_v4().simple().to_string();
    let a_id = format!("cha-{suffix}a");
    let b_id = format!("cha-{suffix}b");
    let empty_id = format!("cha-{suffix}c");
    let a = project(&a_id);
    let b = project(&b_id);
    let empty = project(&empty_id);

    seed(&admin, &a_id, "a").await;
    seed(&admin, &b_id, "b").await;
    // Force merges so AggregatingMergeTree state and FINAL paths are what the
    // assertions read, not unmerged parts.
    for table in [
        "events",
        "sessions",
        "network",
        "errors",
        "vitals",
        "replay_index",
        "usage_daily",
    ] {
        admin
            .query(&format!("OPTIMIZE TABLE turmeric.{table} FINAL"))
            .execute()
            .await
            .expect("optimize");
    }

    // Deprovision leftovers from a crashed earlier run, then provision.
    for p in [&a, &b, &empty] {
        turmeric_chaccess::deprovision(&admin, p)
            .await
            .expect("clean deprovision");
    }
    let creds_a = turmeric_chaccess::ensure_project(&admin, &a)
        .await
        .expect("provision A");
    let creds_b = turmeric_chaccess::ensure_project(&admin, &b)
        .await
        .expect("provision B");
    let creds_empty = turmeric_chaccess::ensure_project(&admin, &empty)
        .await
        .expect("provision empty");
    let added = format!("chaccess_{suffix}");
    admin.query(&format!("CREATE TABLE turmeric.{added} (project_id String, secret String) ENGINE = MergeTree ORDER BY project_id")).execute().await.expect("new table");
    admin
        .query(&format!(
            "INSERT INTO turmeric.{added} VALUES ('{a_id}', 'a'), ('{b_id}', 'b')"
        ))
        .execute()
        .await
        .expect("new table seed");
    // Routine sync covers a new table without rotating an existing password.
    assert!(
        turmeric_chaccess::ensure_project_once(&admin, &a)
            .await
            .expect("routine sync A")
            .is_none(),
        "an existing user keeps its password"
    );
    #[derive(clickhouse::Row, serde::Deserialize)]
    struct ReaderRows {
        n: u64,
    }
    let surviving: ReaderRows = as_user(&url, &creds_a)
        .query("SELECT count() AS n FROM turmeric.events")
        .fetch_one()
        .await
        .expect("routine sync keeps the running reader valid");
    assert_eq!(surviving.n, 1);

    // Explicit re-provision rotates, so the original A credentials no longer
    // authenticate.
    let creds_a2 = turmeric_chaccess::ensure_project(&admin, &a)
        .await
        .expect("re-provision A");
    assert_eq!(creds_a2.user, creds_a.user);
    assert_ne!(creds_a2.password, creds_a.password);
    expect_fetch_err(
        &as_user(&url, &creds_a),
        "SELECT count() AS rows FROM turmeric.events",
        "superseded password",
    )
    .await;

    let a_client = as_user(&url, &creds_a2);
    let b_client = as_user(&url, &creds_b);
    let empty_client = as_user(&url, &creds_empty);
    for (id, person) in [(&a_id, "alice"), (&b_id, "bob")] {
        admin.query("INSERT INTO turmeric.person_distinct_id (project_id, distinct_id, person_id, version, expire_at) VALUES (?, 'shared', ?, 1, now() + INTERVAL 1 DAY)")
            .bind(id).bind(person).execute().await.unwrap();
        if id == &b_id {
            admin.query("INSERT INTO turmeric.person_distinct_id (project_id, distinct_id, person_id, version, expire_at) VALUES (?, 'foreign-only', ?, 1, now() + INTERVAL 1 DAY)")
                .bind(id).bind(person).execute().await.unwrap();
        }
        admin
            .query(&format!(
                "SYSTEM RELOAD DICTIONARY turmeric.`person_identity_{id}`"
            ))
            .execute()
            .await
            .unwrap();
    }
    let own = turmeric_protocol::identity::resolution_sql(&a_id, "'shared'").unwrap();
    assert_eq!(
        a_client
            .query(&format!("SELECT {own} AS value"))
            .fetch_one::<DictionaryValue>()
            .await
            .unwrap()
            .value,
        "alice"
    );
    let other = turmeric_protocol::identity::resolution_sql(&b_id, "'shared'").unwrap();
    assert!(
        a_client
            .query(&format!("SELECT {other} AS value"))
            .fetch_one::<DictionaryValue>()
            .await
            .is_err()
    );
    // A known B-only key must not exist in A's filtered dictionary, even after
    // the administrator has populated both dictionary caches.
    let foreign = turmeric_protocol::identity::resolution_sql(&a_id, "'foreign-only'").unwrap();
    assert_eq!(
        a_client
            .query(&format!("SELECT {foreign} AS value"))
            .fetch_one::<DictionaryValue>()
            .await
            .unwrap()
            .value,
        "foreign-only"
    );
    admin
        .query("SYSTEM RELOAD DICTIONARY turmeric.person_identity")
        .execute()
        .await
        .unwrap();
    let denied = a_client
        .query(&format!("SELECT dictGetOrDefault('turmeric.person_identity', 'person_id', tuple('{b_id}', 'shared'), 'MISSING') AS value"))
        .fetch_one::<DictionaryValue>()
        .await
        .expect_err("global dictionary must remain inaccessible");
    assert!(
        matches!(&denied, clickhouse::error::Error::BadResponse(message) if message.contains("ACCESS_DENIED")),
        "expected authorization denial, got {denied}"
    );
    expect_fetch_err(
        &a_client,
        "SELECT count() AS rows FROM turmeric.person_distinct_id",
        "identity source table",
    )
    .await;
    assert_eq!(
        count(
            &a_client,
            &format!("SELECT count() AS rows FROM turmeric.{added}")
        )
        .await,
        1,
        "re-provision covers newly added table"
    );

    // Case 1 + 4: each user sees exactly its own rows; the empty project is
    // indistinguishable from a wrong project.
    for table in ["events", "network", "errors", "vitals", "replay_index"] {
        let sql = format!("SELECT count() AS rows FROM turmeric.{table}");
        assert_eq!(count(&a_client, &sql).await, 1, "A in {table}");
        assert_eq!(count(&b_client, &sql).await, 1, "B in {table}");
        assert_eq!(count(&empty_client, &sql).await, 0, "empty in {table}");
        // Explicit wrong-project predicate still returns zero, not an error.
        let wrong =
            format!("SELECT count() AS rows FROM turmeric.{table} WHERE project_id = '{b_id}'");
        assert_eq!(
            count(&a_client, &wrong).await,
            0,
            "A asking for B in {table}"
        );
    }
    // Usage retains one row per contribution, not one physical row per day.
    let sql = "SELECT sum(events) AS rows FROM turmeric.usage_daily";
    assert_eq!(count(&a_client, sql).await, 1);
    assert_eq!(count(&b_client, sql).await, 1);
    assert_eq!(count(&empty_client, sql).await, 0);
    assert_eq!(
        count(&a_client, &format!("{sql} WHERE project_id = '{b_id}'")).await,
        0
    );
    // Sessions: aggregating table via FINAL and via merge functions.
    assert_eq!(
        count(
            &a_client,
            "SELECT count() AS rows FROM turmeric.sessions FINAL"
        )
        .await,
        1,
        "A sessions FINAL"
    );
    assert_eq!(
        count(
            &a_client,
            "SELECT countMerge(event_count) AS rows FROM turmeric.sessions"
        )
        .await,
        1,
        "A sessions countMerge"
    );
    assert_eq!(
        count(
            &a_client,
            "SELECT countMerge(event_count) AS rows FROM turmeric.sessions FINAL"
        )
        .await,
        1,
        "A sessions FINAL countMerge"
    );
    assert_eq!(
        count(
            &b_client,
            "SELECT count() AS rows FROM turmeric.sessions FINAL"
        )
        .await,
        1,
        "B sessions FINAL"
    );
    assert_eq!(
        count(
            &empty_client,
            "SELECT count() AS rows FROM turmeric.sessions FINAL"
        )
        .await,
        0,
        "empty sessions FINAL"
    );
    assert_eq!(
        count(
            &a_client,
            &format!(
                "SELECT count() AS rows FROM turmeric.sessions FINAL WHERE project_id = '{b_id}'"
            )
        )
        .await,
        0
    );
    // The usage view has no policy of its own; it must read `sessions`
    // through the caller's row policy.
    assert_eq!(
        count(
            &a_client,
            "SELECT count() AS rows FROM turmeric.usage_session_daily"
        )
        .await,
        1,
        "A usage_session_daily"
    );
    assert_eq!(
        count(
            &empty_client,
            "SELECT count() AS rows FROM turmeric.usage_session_daily"
        )
        .await,
        0,
        "empty usage_session_daily"
    );

    // A plain view over a policy-protected table must not widen the policy:
    // if it ran with definer rights, A would see B's session too.
    match a_client
        .query("SELECT count() AS rows FROM turmeric.session_frustration")
        .fetch_one::<Count>()
        .await
    {
        Err(_) => {}
        Ok(row) => assert_eq!(row.rows, 1, "view session_frustration leaked rows"),
    }

    // Admin sanity: the seed really holds both projects' rows.
    assert!(
        count(&admin, "SELECT count() AS rows FROM turmeric.events").await >= 2,
        "admin sees seeded events"
    );

    // Case 2: bypass attempts. A `SETTINGS` clause is refused outright under
    // `readonly = 1`, so neither a raised cap nor a disabled policy is
    // reachable from the tenant's query.
    for (sql, what) in [
        (
            "SELECT count() AS rows FROM turmeric.events SETTINGS max_rows_to_read = 0",
            "SETTINGS max_rows_to_read trick",
        ),
        (
            "SELECT count() AS rows FROM turmeric.events SETTINGS readonly = 0",
            "SETTINGS readonly trick",
        ),
        (
            "SELECT count() AS rows FROM turmeric.events SETTINGS max_memory_usage = 0",
            "SETTINGS max_memory_usage trick",
        ),
    ] {
        expect_fetch_err(&a_client, sql, what).await;
    }
    let ports = support::probe_ports();
    let native_port = ports.clickhouse_native;
    let remote_sql =
        format!("SELECT count() AS rows FROM remote('127.0.0.1:{native_port}', turmeric.events)");
    let remote_secure_sql = format!(
        "SELECT count() AS rows FROM remoteSecure('127.0.0.1:{native_port}', turmeric.events)"
    );
    let url_sql = format!(
        "SELECT count() AS rows FROM url('http://127.0.0.1:{}/', CSV, 'x UInt8')",
        ports.clickhouse_http
    );
    let s3_sql = format!(
        "SELECT count() AS rows FROM s3('http://127.0.0.1:{}/b/k', 'CSV', 'x UInt8')",
        ports.s3
    );
    let postgresql_sql = format!(
        "SELECT count() AS rows FROM postgresql('127.0.0.1:{}', 'turmeric', 't', 'u', 'p')",
        ports.postgres
    );
    for (sql, what) in [
        (remote_sql.as_str(), "remote() table function"),
        (remote_secure_sql.as_str(), "remoteSecure() table function"),
        (url_sql.as_str(), "url() table function"),
        (
            "SELECT count() AS rows FROM file('/tmp/x', CSV, 'x UInt8')",
            "file() table function",
        ),
        (s3_sql.as_str(), "s3() table function"),
        (postgresql_sql.as_str(), "postgresql() table function"),
        ("SELECT count() AS rows FROM system.parts", "system.parts"),
        (
            "SELECT count() AS rows FROM system.query_log",
            "system.query_log",
        ),
        (
            "SELECT count() AS rows FROM system.columns WHERE database != 'turmeric'",
            "system.columns outside turmeric",
        ),
        (
            "SELECT count() AS rows FROM INFORMATION_SCHEMA.COLUMNS WHERE table_schema NOT IN ('turmeric', 'TURMERIC')",
            "INFORMATION_SCHEMA.COLUMNS outside turmeric",
        ),
    ] {
        // A fetch error is a pass; a success must have returned zero rows.
        match a_client.query(sql).fetch_one::<Count>().await {
            Err(_) => {}
            Ok(row) => assert_eq!(row.rows, 0, "{what} returned rows: {sql}"),
        }
    }

    let dictionary_db = format!("chaccess_dictionary_{suffix}");
    admin
        .query(&format!("CREATE DATABASE {dictionary_db}"))
        .execute()
        .await
        .expect("create external dictionary database");
    admin
        .query(&format!(
            "CREATE DICTIONARY {dictionary_db}.secrets (id UInt64, value String) \
             PRIMARY KEY id SOURCE(CLICKHOUSE(HOST '127.0.0.1' PORT {native_port} USER 'default' \
             QUERY 'SELECT toUInt64(1) AS id, toString(42) AS value')) \
             LAYOUT(FLAT()) LIFETIME(0)"
        ))
        .execute()
        .await
        .expect("create external dictionary");
    let dictionary_query =
        format!("SELECT dictGetString('{dictionary_db}.secrets', 'value', toUInt64(1)) AS value");
    let known = admin
        .query(&dictionary_query)
        .fetch_one::<DictionaryValue>()
        .await
        .expect("admin reads existing external dictionary");
    assert_eq!(known.value, "42");
    let denied = a_client
        .query(&dictionary_query)
        .fetch_one::<DictionaryValue>()
        .await
        .expect_err("project user must not read external dictionary");
    assert!(
        matches!(&denied, clickhouse::error::Error::BadResponse(message) if message.contains("ACCESS_DENIED")),
        "expected dictionary authorization denial, got {denied}"
    );
    admin
        .query(&format!("DROP DATABASE {dictionary_db}"))
        .execute()
        .await
        .expect("drop external dictionary database");

    // Case 3: every write class fails.
    for (sql, what) in [
        (
            "INSERT INTO turmeric.events (project_id) VALUES ('x')",
            "INSERT",
        ),
        ("ALTER TABLE turmeric.events DELETE WHERE 1", "ALTER DELETE"),
        (
            "ALTER TABLE turmeric.events UPDATE project_id = 'x' WHERE 1",
            "ALTER UPDATE",
        ),
        ("DELETE FROM turmeric.events WHERE 1", "lightweight DELETE"),
        ("TRUNCATE TABLE turmeric.events", "TRUNCATE"),
        ("CREATE TABLE turmeric.pwn (x UInt8)", "CREATE TABLE"),
        ("DROP TABLE turmeric.events", "DROP TABLE"),
        ("CREATE USER pwn", "CREATE USER"),
        ("KILL QUERY WHERE 1", "KILL QUERY"),
        ("OPTIMIZE TABLE turmeric.events", "OPTIMIZE"),
    ] {
        expect_err(&a_client, sql, what).await;
    }

    // Grants audit: no system.*, no grant options, no source grants, and no
    // SELECT on the identity source table (dictGet runs that source as the caller).
    #[derive(Debug, clickhouse::Row, Deserialize)]
    struct GrantRow {
        access_type: String,
        database: Option<String>,
        table: Option<String>,
        is_partial_revoke: u8,
        grant_option: u8,
    }
    let grants: Vec<GrantRow> = admin
        .query(
            "SELECT toString(access_type) AS access_type, database, table, is_partial_revoke, grant_option \
             FROM system.grants WHERE role_name = 'turmeric_ro'",
        )
        .fetch_all()
        .await
        .expect("read role grants");
    assert!(
        grants.iter().any(|g| g.access_type == "SELECT"
            && g.database.as_deref() == Some("turmeric")
            && g.table.as_deref() == Some("events")
            && g.is_partial_revoke == 0),
        "role must hold SELECT on turmeric.events: {grants:?}"
    );
    assert!(
        !grants.iter().any(|g| g.access_type == "SELECT"
            && g.database.as_deref() == Some("turmeric")
            && g.table.as_deref() == Some("person_distinct_id")
            && g.is_partial_revoke == 0),
        "role must not SELECT person_distinct_id: {grants:?}"
    );
    assert!(
        !grants.iter().any(|g| g.access_type == "SELECT"
            && ((g.database.as_deref() == Some("turmeric")
                && g.table.as_deref() == Some("hidden_key_rows"))
                || g.database.as_deref() == Some("turmeric_internal"))
            && g.is_partial_revoke == 0),
        "role must not SELECT the hidden-key registry or private database: {grants:?}"
    );
    for g in &grants {
        assert_eq!(g.grant_option, 0, "no grant option may be held: {g:?}");
        assert!(
            g.database.as_deref() != Some("system"),
            "no system.* grant may be held: {g:?}"
        );
        let source = matches!(
            g.access_type.as_str(),
            "REMOTE" | "URL" | "FILE" | "S3" | "POSTGRES" | "MYSQL" | "MONGO" | "ODBC" | "JDBC"
        ) && g.is_partial_revoke == 0;
        assert!(!source, "no table-function source grant may be held: {g:?}");
    }

    // Case 5b: a tiny quota trips, then production limits restore service.
    let tiny = Limits {
        quota_max_read_rows: 1,
        quota_max_read_bytes: 1,
        quota_max_query_selects: 100,
    };
    let creds_tiny = turmeric_chaccess::ensure_project_with_limits(&admin, &a, tiny)
        .await
        .expect("provision A with tiny quota");
    let tiny_client = as_user(&url, &creds_tiny);
    // The profile already read this statement's rows during earlier checks
    // under the previous password — quota counts per user name, so this fresh
    // SELECT must exceed read_rows = 1 almost immediately. Retry-free: one
    // attempt that scans the (two-project) table exceeds one row.
    let quota_result = tiny_client
        .query("SELECT count() AS rows FROM turmeric.events")
        .fetch_one::<Count>()
        .await;
    let quota_error = quota_result.expect_err("tiny quota must reject reads");
    assert!(
        quota_error.to_string().contains("QUOTA_EXCEEDED"),
        "{quota_error}"
    );
    // Restore production limits and a fresh password.
    let creds_final = turmeric_chaccess::ensure_project(&admin, &a)
        .await
        .expect("restore A");
    let final_client = as_user(&url, &creds_final);
    assert_eq!(
        count(&final_client, "SELECT count() AS rows FROM turmeric.events").await,
        1,
        "A reads again after quota restore"
    );

    // rotate_password: old fails, new works.
    let rotated = turmeric_chaccess::rotate_password(&admin, &b)
        .await
        .expect("rotate B");
    expect_fetch_err(
        &as_user(&url, &creds_b),
        "SELECT count() AS rows FROM turmeric.events",
        "pre-rotation password",
    )
    .await;
    assert_eq!(
        count(
            &as_user(&url, &rotated),
            "SELECT count() AS rows FROM turmeric.events"
        )
        .await,
        1,
        "B reads with rotated password"
    );

    // Drift: a grant added to the shared role outside provisioning. Under each
    // shape below, A stays row-filtered to its own project, B's and the global
    // dictionaries stay refused, and the next routine sync removes the grant.
    // A routine sync of another project must not change A's access first.
    // `final_client` is the only A credential still valid here.
    for other_project in [&b, &empty] {
        assert!(
            turmeric_chaccess::ensure_project_once(&admin, other_project)
                .await
                .expect("routine sync of another project")
                .is_none(),
            "a routine sync keeps existing users"
        );
    }
    assert_eq!(
        final_client
            .query(&format!("SELECT {own} AS value"))
            .fetch_one::<DictionaryValue>()
            .await
            .expect("own dictionary after other syncs")
            .value,
        "alice"
    );
    let own_identity_rows = count(
        &admin,
        &format!(
            "SELECT count() AS rows FROM turmeric.person_distinct_id WHERE project_id = '{a_id}'"
        ),
    )
    .await;
    let other_dictionary = format!("SELECT {other} AS value");
    let global_dictionary = format!(
        "SELECT dictGetOrDefault('turmeric.person_identity', 'person_id', tuple('{b_id}', 'shared'), 'MISSING') AS value"
    );
    for (drift, live) in [
        (
            "GRANT SELECT ON *.* TO turmeric_ro",
            "database IS NULL AND table IS NULL",
        ),
        (
            "GRANT SELECT ON turmeric.* TO turmeric_ro",
            "database = 'turmeric' AND table IS NULL",
        ),
        (
            "GRANT SELECT ON turmeric.person_distinct_id TO turmeric_ro",
            "database = 'turmeric' AND table = 'person_distinct_id'",
        ),
    ] {
        admin
            .query(drift)
            .execute()
            .await
            .expect("inject drift grant");
        assert_eq!(
            count(
                &final_client,
                "SELECT count() AS rows FROM turmeric.person_distinct_id"
            )
            .await,
            own_identity_rows,
            "identity source stays row-filtered under `{drift}`"
        );
        expect_access_denied(
            &final_client,
            &other_dictionary,
            "B's dictionary under drift",
        )
        .await;
        expect_access_denied(
            &final_client,
            &global_dictionary,
            "global dictionary under drift",
        )
        .await;
        turmeric_chaccess::ensure_project_once(&admin, &b)
            .await
            .expect("repair sync");
        assert_eq!(
            count(
                &admin,
                &format!(
                    "SELECT count() AS rows FROM system.grants WHERE role_name = 'turmeric_ro' \
                     AND access_type = 'SELECT' AND is_partial_revoke = 0 AND {live}"
                ),
            )
            .await,
            0,
            "the next routine sync removes `{drift}`"
        );
        expect_fetch_err(
            &final_client,
            "SELECT count() AS rows FROM turmeric.person_distinct_id",
            "identity source after repair",
        )
        .await;
        expect_fetch_err(
            &final_client,
            "SELECT count() AS rows FROM system.grants",
            "system table after repair",
        )
        .await;
        expect_fetch_err(
            &final_client,
            "SELECT count() AS rows FROM turmeric.person_identity",
            "global identity dictionary table after repair",
        )
        .await;
        assert_eq!(
            final_client
                .query(&format!("SELECT {own} AS value"))
                .fetch_one::<DictionaryValue>()
                .await
                .expect("own dictionary after repair")
                .value,
            "alice"
        );
    }

    // deprovision: user and policies gone; second call still succeeds.
    turmeric_chaccess::deprovision(&admin, &empty)
        .await
        .expect("deprovision empty");
    turmeric_chaccess::deprovision(&admin, &empty)
        .await
        .expect("deprovision empty twice");
    expect_fetch_err(
        &as_user(&url, &creds_empty),
        "SELECT count() AS rows FROM turmeric.events",
        "deprovisioned user",
    )
    .await;
    let remaining: Count = admin
        .query(
            "SELECT count() AS rows FROM system.row_policies \
             WHERE database = 'turmeric' AND short_name = ?",
        )
        .bind(format!("turmeric_ro_{empty_id}"))
        .fetch_one()
        .await
        .expect("count deprovisioned policies");
    assert_eq!(remaining.rows, 0, "deprovision drops every policy");

    // Cleanup so a re-run starts from known users.
    admin
        .query(&format!("DROP TABLE turmeric.{added}"))
        .execute()
        .await
        .expect("drop added table");
    for p in [&a, &b] {
        turmeric_chaccess::deprovision(&admin, p)
            .await
            .expect("cleanup deprovision");
    }
}
