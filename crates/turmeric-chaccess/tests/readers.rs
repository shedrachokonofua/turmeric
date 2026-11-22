//! Mounted project-reader factory against real ClickHouse (spec §10).
//!
//! Passwords come only from the documented JSON file. The writer client seeds
//! rows and is not given to the factory.

use chrono::{DateTime, Utc};
use clickhouse::Client;
use serde::Deserialize;
use turmeric_chaccess::{ReaderFactory, ReaderManifest};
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

fn project(id: &str) -> Project {
    Project {
        id: Uuid::new_v4(),
        org_id: Uuid::new_v4(),
        slug: id.into(),
        name: id.into(),
        ch_project_id: id.into(),
        version: 1,
        managed_by: None,
        created_at: Utc::now(),
    }
}

struct Dir(std::path::PathBuf);
impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn write_manifest(body: &str) -> (Dir, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("turmeric-readers-{}", Uuid::new_v4().simple()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("credentials.json");
    std::fs::write(&path, body).unwrap();
    (Dir(dir), path)
}

async fn seed(admin: &Client, project_id: &str, event: &str) {
    #[derive(clickhouse::Row, serde::Serialize)]
    struct Row<'a> {
        project_id: &'a str,
        #[serde(with = "clickhouse::serde::uuid")]
        uuid: Uuid,
        event: &'a str,
        distinct_id: &'a str,
        session_id: &'a str,
        #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
        ts: DateTime<Utc>,
        #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
        client_ts: DateTime<Utc>,
        #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
        sent_at: DateTime<Utc>,
        #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
        received_at: DateTime<Utc>,
        properties: String,
        person_properties: String,
        groups: std::collections::BTreeMap<String, String>,
        release: &'a str,
        trace_id: &'a str,
        span_id: &'a str,
        batch_id: &'a str,
        #[serde(with = "clickhouse::serde::chrono::datetime")]
        expire_at: DateTime<Utc>,
    }
    let ts: DateTime<Utc> = "2026-10-20T12:00:00Z".parse().unwrap();
    let mut insert = admin
        .insert_unescaped::<Row<'_>>("turmeric.events")
        .await
        .unwrap();
    insert
        .write(&Row {
            project_id,
            uuid: Uuid::new_v4(),
            event,
            distinct_id: "anon",
            session_id: "s",
            ts,
            client_ts: ts,
            sent_at: ts,
            received_at: ts,
            properties: "{}".into(),
            person_properties: "{}".into(),
            groups: Default::default(),
            release: "",
            trace_id: "",
            span_id: "",
            batch_id: "",
            expire_at: "2099-01-01T00:00:00Z".parse().unwrap(),
        })
        .await
        .unwrap();
    insert.end().await.unwrap();
}

#[derive(clickhouse::Row, Deserialize, Debug)]
struct Name {
    event: String,
}

async fn names(reader: &Client) -> Vec<String> {
    reader
        .query("SELECT event FROM turmeric.events ORDER BY event")
        .fetch_all::<Name>()
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.event)
        .collect()
}

#[tokio::test]
async fn mounted_readers_isolate_projects_and_fail_closed() {
    let Some(url) = clickhouse_url() else {
        return;
    };
    let suffix = Uuid::new_v4().simple().to_string();
    let a = format!("rda-{suffix}");
    let b = format!("rdb-{suffix}");
    let sentinel = format!("sentinel-{suffix}-do-not-leak");
    let admin = turmeric_store::client(&url, "default", "");
    let Some(control) = support::migration_control().await else {
        return;
    };
    turmeric_store::migrate(&admin, &control).await.unwrap();
    let cred_a = turmeric_chaccess::ensure_project(&admin, &project(&a))
        .await
        .unwrap();
    let cred_b = turmeric_chaccess::ensure_project(&admin, &project(&b))
        .await
        .unwrap();
    seed(&admin, &a, "alpha").await;
    seed(&admin, &b, "beta").await;

    let body = format!(
        r#"{{"version":2,"projects":{{"{a}":{{"password":"{}"}},"{b}":{{"password":"{}"}}}},"restricted":{{}}}}"#,
        cred_a.password, cred_b.password
    );
    let (dir, path) = write_manifest(&body);
    let loaded = ReaderManifest::load(&path).unwrap();
    assert!(!format!("{loaded:?}").contains(&cred_a.password));
    let factory = ReaderFactory::mounted(&url, path.as_path()).unwrap();
    let reader_a = factory.project_capability(&a).unwrap();
    let reader_b = factory.project_capability(&b).unwrap();
    assert_eq!(names(reader_a.client()).await, vec!["alpha".to_owned()]);
    assert_eq!(names(reader_b.client()).await, vec!["beta".to_owned()]);
    assert!(
        reader_a
            .client()
            .query("INSERT INTO turmeric.events (project_id, event) VALUES ('x', 'nope')")
            .execute()
            .await
            .is_err()
    );

    // Replacing the one mounted document drops A without a restart. The
    // factory has no writer to fall back to.
    std::fs::write(
        &path,
        format!(
            r#"{{"version":2,"projects":{{"{b}":{{"password":"{}"}}}},"restricted":{{}}}}"#,
            cred_b.password
        ),
    )
    .unwrap();
    let missing = factory.project_capability(&a).unwrap_err();
    let rendered = format!("{missing} {missing:?}");
    assert!(!rendered.contains(&cred_a.password), "{rendered}");
    assert!(!rendered.contains(&sentinel), "{rendered}");
    let capability_b = factory.project_capability(&b).unwrap();
    assert_eq!(names(capability_b.client()).await, vec!["beta".to_owned()]);

    // A wrong password is presented to ClickHouse, not retried with the
    // writer or any other credential.
    std::fs::write(
        &path,
        format!(
            r#"{{"version":2,"projects":{{"{a}":{{"password":"{sentinel}"}}}},"restricted":{{}}}}"#
        ),
    )
    .unwrap();
    let capability = factory.project_capability(&a).unwrap();
    let failed = capability
        .client()
        .query("SELECT event FROM turmeric.events")
        .fetch_all::<Name>()
        .await
        .unwrap_err();
    let rendered = failed.to_string();
    assert!(!rendered.contains(&sentinel), "{rendered}");
    assert!(!rendered.contains(&cred_a.password), "{rendered}");

    std::fs::remove_file(&path).unwrap();
    let err = factory.project_capability(&a).unwrap_err();
    let rendered = format!("{err} {err:?}");
    assert!(!rendered.contains(&sentinel), "{rendered}");
    assert!(!rendered.contains(&cred_a.password), "{rendered}");
    drop(dir);

    let over = format!(
        "{}sentinel-{sentinel}",
        " ".repeat(turmeric_chaccess::MAX_MANIFEST_BYTES + 1)
    );
    let (_over, over_path) = write_manifest(&over);
    let err = ReaderManifest::load(&over_path).unwrap_err();
    let rendered = format!("{err} {err:?}");
    assert!(rendered.contains("limit"), "{rendered}");
    assert!(!rendered.contains(&sentinel), "{rendered}");
}
