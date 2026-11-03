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
    turmeric_store::migrate(&admin).await.unwrap();
    let cred_a = turmeric_chaccess::ensure_project(&admin, &project(&a))
        .await
        .unwrap();
    let cred_b = turmeric_chaccess::ensure_project(&admin, &project(&b))
        .await
        .unwrap();
    seed(&admin, &a, "alpha").await;
    seed(&admin, &b, "beta").await;

    let body = format!(
        r#"{{"projects":{{"{a}":{{"password":"{}"}},"{b}":{{"password":"{}"}}}}}}"#,
        cred_a.password, cred_b.password
    );
    let (_dir, path) = write_manifest(&body);
    let loaded = ReaderManifest::load(&path).unwrap();
    assert!(!format!("{loaded:?}").contains(&cred_a.password));
    let factory = ReaderFactory::new(&url, loaded);
    let reader_a = factory.reader(&a).unwrap();
    let reader_b = factory.reader(&b).unwrap();
    assert_eq!(names(&reader_a).await, vec!["alpha".to_owned()]);
    assert_eq!(names(&reader_b).await, vec!["beta".to_owned()]);
    assert!(
        reader_a
            .query("INSERT INTO turmeric.events (project_id, event) VALUES ('x', 'nope')")
            .execute()
            .await
            .is_err()
    );

    // Replacement drops A. The new factory has no writer to fall back to.
    let (_kept, kept) = write_manifest(&format!(
        r#"{{"projects":{{"{b}":{{"password":"{}"}}}}}}"#,
        cred_b.password
    ));
    let replaced = ReaderFactory::new(&url, ReaderManifest::load(&kept).unwrap());
    let missing = replaced.reader(&a).unwrap_err();
    let rendered = format!("{missing} {missing:?}");
    assert!(!rendered.contains(&cred_a.password), "{rendered}");
    assert!(!rendered.contains(&sentinel), "{rendered}");
    assert_eq!(
        names(&replaced.reader(&b).unwrap()).await,
        vec!["beta".to_owned()]
    );

    let (_wrong, wrong_path) = write_manifest(&format!(
        r#"{{"projects":{{"{a}":{{"password":"{sentinel}"}}}}}}"#
    ));
    let wrong = ReaderFactory::new(&url, ReaderManifest::load(&wrong_path).unwrap());
    let failed = wrong
        .reader(&a)
        .unwrap()
        .query("SELECT event FROM turmeric.events")
        .fetch_all::<Name>()
        .await
        .unwrap_err();
    let rendered = failed.to_string();
    assert!(!rendered.contains(&sentinel), "{rendered}");
    assert!(!rendered.contains(&cred_a.password), "{rendered}");

    let over = " ".repeat(turmeric_chaccess::MAX_MANIFEST_BYTES + 1);
    let (_over, over_path) = write_manifest(&over);
    let err = ReaderManifest::load(&over_path).unwrap_err();
    let rendered = format!("{err} {err:?}");
    assert!(rendered.contains("limit"), "{rendered}");
    assert!(!rendered.contains(&sentinel), "{rendered}");
}

#[tokio::test]
async fn provisioning_another_project_does_not_interrupt_a_reader() {
    let Some(url) = clickhouse_url() else {
        return;
    };
    let suffix = Uuid::new_v4().simple().to_string();
    let a = format!("rpa-{suffix}");
    let b = format!("rpb-{suffix}");
    let admin = turmeric_store::client(&url, "default", "");
    turmeric_store::migrate(&admin).await.unwrap();
    let cred_a = turmeric_chaccess::ensure_project(&admin, &project(&a))
        .await
        .unwrap();
    turmeric_chaccess::ensure_project(&admin, &project(&b))
        .await
        .unwrap();
    seed(&admin, &a, "alpha").await;

    let body = format!(
        r#"{{"projects":{{"{a}":{{"password":"{}"}}}}}}"#,
        cred_a.password
    );
    let (_dir, path) = write_manifest(&body);
    let reader = ReaderFactory::new(&url, ReaderManifest::load(&path).unwrap())
        .reader(&a)
        .unwrap();
    let churn_admin = admin.clone();
    let churn_project = project(&b);
    let churn = async move {
        for _ in 0..20 {
            turmeric_chaccess::ensure_project(&churn_admin, &churn_project)
                .await
                .unwrap();
        }
    };
    let reads = async {
        for _ in 0..100 {
            assert_eq!(names(&reader).await, vec!["alpha".to_owned()]);
        }
    };
    tokio::join!(churn, reads);
}

#[tokio::test]
async fn routine_sync_removes_a_broad_role_grant_without_breaking_readers() {
    let Some(url) = clickhouse_url() else {
        return;
    };
    let suffix = Uuid::new_v4().simple().to_string();
    let a = format!("rga-{suffix}");
    let b = format!("rgb-{suffix}");
    let admin = turmeric_store::client(&url, "default", "");
    turmeric_store::migrate(&admin).await.unwrap();
    let cred_a = turmeric_chaccess::ensure_project(&admin, &project(&a))
        .await
        .unwrap();
    seed(&admin, &a, "alpha").await;
    admin
        .query("GRANT SELECT ON turmeric.* TO turmeric_ro")
        .execute()
        .await
        .unwrap();
    turmeric_chaccess::ensure_project_once(&admin, &project(&b))
        .await
        .unwrap();
    let broad: u64 = admin
        .query(
            "SELECT count() FROM system.grants WHERE role_name = 'turmeric_ro' \
             AND access_type = 'SELECT' AND database = 'turmeric' \
             AND (table IS NULL OR table = '') AND is_partial_revoke = 0",
        )
        .fetch_one()
        .await
        .unwrap();
    assert_eq!(broad, 0, "the role must not keep a broad SELECT grant");

    let body = format!(
        r#"{{"projects":{{"{a}":{{"password":"{}"}}}}}}"#,
        cred_a.password
    );
    let (_dir, path) = write_manifest(&body);
    let reader = ReaderFactory::new(&url, ReaderManifest::load(&path).unwrap())
        .reader(&a)
        .unwrap();
    assert_eq!(names(&reader).await, vec!["alpha".to_owned()]);
}
