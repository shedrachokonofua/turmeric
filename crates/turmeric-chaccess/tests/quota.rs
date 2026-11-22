//! Project-reader quota isolation (spec §10): one project's exhausted hourly
//! budget must not fail another project's reads.
//!
//! Skips unless `TURMERIC_CLICKHOUSE_URL` is set; `TURMERIC_REQUIRE_SERVICES=1`
//! turns a missing service into a failure. This is its own test binary: it
//! shrinks the shared `turmeric_ro` quota, and cargo runs test binaries one at a
//! time, so no other case reads against the tiny limits.

use chrono::Utc;
use clickhouse::Client;
use serde::Deserialize;
use turmeric_chaccess::{Credentials, Limits};
use turmeric_control::Project;
use uuid::Uuid;

mod support;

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

fn as_user(url: &str, credentials: &Credentials) -> Client {
    Client::default()
        .with_url(url)
        .with_user(&credentials.user)
        .with_password(&credentials.password)
}

#[derive(clickhouse::Row, Deserialize)]
struct Count {
    rows: u64,
}

/// One read of the project's rows, as the project's own reader user.
async fn read(client: &Client) -> Result<u64, clickhouse::error::Error> {
    client
        .query("SELECT count() AS rows FROM turmeric.events")
        .fetch_one::<Count>()
        .await
        .map(|count| count.rows)
}

#[tokio::test]
async fn exhausted_project_budget_does_not_fail_another_project() {
    let Some(url) = clickhouse_url() else { return };
    let admin = turmeric_store::client(&url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("migrate schema");

    let suffix = Uuid::new_v4().simple().to_string();
    // A quota created before the keyed repair has the same limits but no key.
    // The fast path must compare the key too and rewrite it, or every reader
    // shares one bucket.
    let seed = project(&format!("quo-{suffix}-seed"));
    turmeric_chaccess::ensure_project(&admin, &seed)
        .await
        .expect("create the shared quota");
    admin
        .query("ALTER QUOTA turmeric_ro NOT KEYED")
        .execute()
        .await
        .expect("unkey the shared quota");
    turmeric_chaccess::ensure_project(&admin, &seed)
        .await
        .expect("repair the shared quota");
    #[derive(clickhouse::Row, Deserialize)]
    struct Keyed {
        keys: Vec<String>,
    }
    let repaired: Keyed = admin
        .query(
            "SELECT arrayMap(key -> toString(key), keys) AS keys \
             FROM system.quotas WHERE name = 'turmeric_ro'",
        )
        .fetch_one()
        .await
        .expect("read the shared quota key");
    assert_eq!(repaired.keys, ["user_name"]);

    let a = project(&format!("quo-{suffix}a"));
    let b = project(&format!("quo-{suffix}b"));
    // Three queries per interval for each reader. Row and byte limits keep
    // their production values so only the query budget can trip.
    let tiny = Limits {
        quota_max_query_selects: 3,
        ..Limits::default()
    };
    let creds_a = turmeric_chaccess::ensure_project_with_limits(&admin, &a, tiny)
        .await
        .expect("provision A with tiny quota");
    let creds_b = turmeric_chaccess::ensure_project_with_limits(&admin, &b, tiny)
        .await
        .expect("provision B with tiny quota");
    let client_a = as_user(&url, &creds_a);
    let client_b = as_user(&url, &creds_b);

    // A spends its budget until ClickHouse refuses it.
    let mut a_refusal = None;
    for _ in 0..10 {
        if let Err(error) = read(&client_a).await {
            a_refusal = Some(error.to_string());
            break;
        }
    }
    let a_again = read(&client_a).await.err().map(|error| error.to_string());
    // B reads while A is refused: its own budget must still be there.
    let mut b_reads = Vec::new();
    for _ in 0..3 {
        b_reads.push(read(&client_b).await.map_err(|error| error.to_string()));
    }

    // Restore production limits before asserting, so a failed assertion cannot
    // leak the tiny quota into later test binaries.
    turmeric_chaccess::ensure_project(&admin, &a)
        .await
        .expect("restore A");
    turmeric_chaccess::ensure_project(&admin, &b)
        .await
        .expect("restore B");

    let a_refusal = a_refusal.expect("A's budget must trip within ten reads");
    assert!(a_refusal.contains("QUOTA_EXCEEDED"), "{a_refusal}");
    assert!(a_again.is_some(), "A stays refused within the interval");
    for (attempt, result) in b_reads.iter().enumerate() {
        assert!(
            result.is_ok(),
            "B read {} failed after A exhausted its budget: {result:?}",
            attempt + 1
        );
    }
}
