//! Mirror schema supports versioned deletion and recreation without physical deletes.

#[path = "support.rs"]
mod support;
use serde::Deserialize;

#[derive(clickhouse::Row, Deserialize, Debug, PartialEq)]
struct State {
    version: u64,
    deleted: u8,
}

#[tokio::test]
async fn definition_mirrors_replace_and_tombstone() {
    let url = match std::env::var("TURMERIC_CLICKHOUSE_URL") {
        Ok(url) => url,
        Err(_) => {
            assert_ne!(
                std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref(),
                Ok("1")
            );
            return;
        }
    };
    let client = clickhouse::Client::default().with_url(url);
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&client, &control).await.unwrap();
    turmeric_store::migrate(&client, &control).await.unwrap();
    let project = uuid::Uuid::new_v4().to_string();
    for (table, key, extra) in [
        ("virtual_events", "name", ", definition"),
        ("property_rules", "name", ", definition"),
        ("lookup_tables", "name", ", definition"),
        ("endpoint_patterns", "pattern", ""),
        ("lookup_rows", "name, key", ", value"),
    ] {
        let key_values = if table == "lookup_rows" {
            "'test', 'key'"
        } else {
            "'test'"
        };
        let extra_values = if extra.is_empty() { "" } else { ", '{}'" };
        let (time_col, time_value) = if table == "lookup_rows" {
            ("", "")
        } else {
            (", updated_at", ", now64(6)")
        };
        for (version, deleted) in [(1, 0), (2, 1), (3, 0)] {
            client.query(&format!("INSERT INTO turmeric.{table} (project_id, {key}{extra}, version, deleted{time_col}) VALUES (?, {key_values}{extra_values}, {version}, {deleted}{time_value})"))
                .bind(&project).execute().await.unwrap();
            let state = client
                .query(&format!(
                    "SELECT version, deleted FROM turmeric.{table} FINAL WHERE project_id = ?"
                ))
                .bind(&project)
                .fetch_one::<State>()
                .await
                .unwrap();
            assert_eq!(state, State { version, deleted });
        }
    }
}
