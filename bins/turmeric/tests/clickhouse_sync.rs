//! The real `turmeric bootstrap clickhouse-sync` artifact and restricted-read
//! lifecycle: versioned manifest, mounted factory, safe SQL, repeat sync,
//! revision, rotation, retirement and the explicit legacy cutover against real
//! Postgres and ClickHouse. Skips without both URLs;
//! `TURMERIC_REQUIRE_SERVICES=1` makes a missing URL fatal.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use clickhouse::{Client, Row};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::Connection as _;
use turmeric_chaccess::{
    MAX_MANIFEST_BYTES, RESTRICTED_SCHEMA_REVISION, ReaderFactory, ReaderManifest,
    RestrictedDescriptor, deprovision_restricted_descriptor, release_test_materializations,
    restricted_descriptor,
};
use turmeric_control::{
    Actor, Control, NewProject, Principal, Project, ProjectSettings, Role, Scope,
};
use turmeric_protocol::ingested::{IngestedBatch, IngestedEvent};
use turmeric_query::AccessSubject;
use uuid::Uuid;

struct TempFile(PathBuf);

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn service(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(_) if std::env::var("TURMERIC_REQUIRE_SERVICES").as_deref() == Ok("1") => {
            panic!("{name} must be set when TURMERIC_REQUIRE_SERVICES=1")
        }
        Err(_) => {
            eprintln!("skipping: {name} not set");
            None
        }
    }
}

fn config(db: &str, ch: &str) -> TempFile {
    let path = std::env::temp_dir().join(format!("turmeric-sync-{}.toml", Uuid::new_v4()));
    std::fs::write(
        &path,
        format!(
            "[control]\ndatabase_url = {db:?}\n\n[clickhouse]\nurl = {ch:?}\nuser = \"default\"\n"
        ),
    )
    .unwrap();
    TempFile(path)
}

fn cli(config: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_turmeric"))
        .arg("--config")
        .arg(config)
        .args(args)
        .env_remove("TURMERIC_CONFIG")
        .env_remove("TURMERIC_DATABASE_URL")
        .env_remove("TURMERIC_CLICKHOUSE_URL")
        .env_remove("TURMERIC_CLICKHOUSE_USER")
        .env_remove("TURMERIC_CLICKHOUSE_PASSWORD")
        .env_remove("TURMERIC_CLICKHOUSE_READERS")
        .output()
        .unwrap()
}

fn succeeded(output: &Output) -> String {
    assert!(
        output.status.success(),
        "command failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

async fn project(control: &Control, org: Uuid, slug: &str, ch: &str) -> Project {
    control
        .create_project(
            NewProject {
                org_id: org,
                slug: slug.into(),
                name: slug.into(),
                ch_project_id: ch.into(),
                origins: vec![format!("https://{slug}.test")],
                settings: ProjectSettings::default(),
            },
            &Actor::Platform,
        )
        .await
        .expect("project")
        .project
}

fn batch(project: &str, event: &str, environment: &str, release: &str) -> IngestedBatch {
    let ts: chrono::DateTime<chrono::Utc> = chrono::Utc::now();
    IngestedBatch {
        batch_id: format!("batch-{}", Uuid::new_v4()),
        project_id: project.into(),
        received_at: ts,
        sent_at: ts,
        skew_ms: 0,
        attempt: 1,
        token_session_id: "sync-session".into(),
        token_user: None,
        events: vec![IngestedEvent {
            uuid: Uuid::new_v4(),
            event: event.into(),
            distinct_id: "sync-anon".into(),
            session_id: "sync-session".into(),
            client_ts: ts,
            ts,
            properties: json!({
                "environment": environment,
                "secret-key": format!("hidden-{environment}"),
            })
            .as_object()
            .unwrap()
            .clone(),
            groups: BTreeMap::new(),
            release: release.into(),
            trace_id: String::new(),
            span_id: String::new(),
        }],
    }
}

fn policy_value(environment: &str, hidden: &[&str], columns: &[&str]) -> serde_json::Value {
    json!({
        "version": 1,
        "hidden_columns": columns,
        "hidden_keys": hidden,
        "data_view": [{
            "source": "event",
            "key": "environment",
            "operator": "is",
            "values": [{"type": "string", "value": environment}],
        }],
    })
}

#[derive(Row, Deserialize)]
struct Count {
    n: u64,
}

#[derive(Row, Deserialize)]
struct Doc {
    properties: String,
}

#[derive(Row, Deserialize)]
struct Release {
    release: Option<String>,
}

#[derive(Row, Deserialize)]
struct GrantedRelease {
    release: String,
}

#[derive(Row, Deserialize)]
struct Who {
    user: String,
}

fn cli_with(config: &Path, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_turmeric"));
    command
        .arg("--config")
        .arg(config)
        .args(args)
        .env_remove("TURMERIC_CONFIG")
        .env_remove("TURMERIC_DATABASE_URL")
        .env_remove("TURMERIC_CLICKHOUSE_URL")
        .env_remove("TURMERIC_CLICKHOUSE_USER")
        .env_remove("TURMERIC_CLICKHOUSE_PASSWORD")
        .env_remove("TURMERIC_CLICKHOUSE_READERS");
    for (name, value) in env {
        command.env(name, value);
    }
    command.output().unwrap()
}

/// One person/profile fixture row, written the way the store writes an event.
#[derive(Serialize, clickhouse::Row)]
struct ProfileEvent {
    project_id: String,
    #[serde(with = "clickhouse::serde::uuid")]
    uuid: Uuid,
    event: String,
    distinct_id: String,
    session_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    ts: chrono::DateTime<chrono::Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    client_ts: chrono::DateTime<chrono::Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    sent_at: chrono::DateTime<chrono::Utc>,
    #[serde(with = "clickhouse::serde::chrono::datetime64::millis")]
    received_at: chrono::DateTime<chrono::Utc>,
    properties: String,
    groups: BTreeMap<String, String>,
    person_properties: String,
    release: String,
    trace_id: String,
    span_id: String,
    batch_id: String,
    #[serde(with = "clickhouse::serde::chrono::datetime")]
    expire_at: chrono::DateTime<chrono::Utc>,
}

async fn insert_profile(
    admin: &Client,
    project: &str,
    distinct_id: &str,
    at: &str,
    person: serde_json::Value,
) {
    let ts: chrono::DateTime<chrono::Utc> = at.parse().expect("profile timestamp");
    let mut insert = admin
        .insert_unescaped::<ProfileEvent>("turmeric.events")
        .await
        .expect("profile insert");
    insert
        .write(&ProfileEvent {
            project_id: project.to_owned(),
            uuid: Uuid::new_v4(),
            event: "profile".into(),
            distinct_id: distinct_id.into(),
            session_id: format!("session-{distinct_id}"),
            ts,
            client_ts: ts,
            sent_at: ts,
            received_at: ts,
            properties: json!({
                "environment": "staging",
                "secret-key": "hidden-profile",
            })
            .to_string(),
            groups: BTreeMap::new(),
            person_properties: person.to_string(),
            release: "2.0.0".into(),
            trace_id: String::new(),
            span_id: String::new(),
            batch_id: String::new(),
            expire_at: "2099-01-01T00:00:00Z".parse().expect("profile retention"),
        })
        .await
        .expect("profile row");
    insert.end().await.expect("profile end");
}

async fn column_expression(admin: &Client, column: &str) -> String {
    #[derive(Row, Deserialize)]
    struct Expression {
        expression: String,
    }
    admin
        .query(
            "SELECT default_expression AS expression FROM system.columns \
             WHERE database = 'turmeric' AND table = 'events' AND name = ?",
        )
        .bind(column)
        .fetch_one::<Expression>()
        .await
        .expect("sanitizer expression")
        .expression
}

async fn column_comment(admin: &Client, column: &str) -> String {
    #[derive(Row, Deserialize)]
    struct Comment {
        comment: String,
    }
    admin
        .query(
            "SELECT comment FROM system.columns \
             WHERE database = 'turmeric' AND table = 'events' AND name = ?",
        )
        .bind(column)
        .fetch_one::<Comment>()
        .await
        .expect("sanitizer comment")
        .comment
}

/// The real pre-upgrade person expression: the current expression without the
/// latest-profile nonemptiness marker.
fn without_snapshot_presence(expression: &str) -> String {
    let prefix_end = expression
        .find(", arrayStringConcat")
        .expect("person sanitizer expression shape");
    expression.replacen(&expression[..prefix_end], "concat('{'", 1)
}

async fn latest_profile(admin: &Client, project: &str, column: &str, distinct_id: &str) -> String {
    #[derive(Row, Deserialize)]
    struct Value {
        value: String,
    }
    admin
        .query(&format!(
            "SELECT {column} AS value FROM turmeric.events \
             WHERE project_id = ? AND distinct_id = ? ORDER BY ts DESC, uuid DESC LIMIT 1"
        ))
        .bind(project)
        .bind(distinct_id)
        .fetch_one::<Value>()
        .await
        .expect("stored sanitized profile")
        .value
}

async fn restricted_latest_profile(
    capability: &turmeric_chaccess::ReadCapability,
    source: &str,
    distinct_id: &str,
) -> String {
    #[derive(Row, Deserialize)]
    struct Profile {
        profile: String,
    }
    capability
        .client()
        .query(&format!(
            "SELECT argMax(person_properties, tuple(ts, uuid)) AS profile \
             FROM {source} WHERE distinct_id = ? AND person_properties != '{{}}'"
        ))
        .bind(distinct_id)
        .fetch_one::<Profile>()
        .await
        .expect("restricted latest profile")
        .profile
}
async fn restricted_count(capability: &turmeric_chaccess::ReadCapability, source: &str) -> u64 {
    capability
        .client()
        .query(&format!("SELECT count() AS n FROM {source}"))
        .fetch_one::<Count>()
        .await
        .expect("safe restricted count")
        .n
}

async fn assert_safe_reads(
    capability: &turmeric_chaccess::ReadCapability,
    descriptor: &RestrictedDescriptor,
    expected: u64,
) {
    assert_eq!(
        restricted_count(capability, &descriptor.sources.events).await,
        expected
    );
    let docs: Vec<Doc> = capability
        .client()
        .query(&format!(
            "SELECT toString(properties) AS properties FROM {}",
            descriptor.sources.events
        ))
        .fetch_all()
        .await
        .expect("sanitized properties");
    assert!(!docs.is_empty());
    for doc in docs {
        assert!(!doc.properties.contains("secret-key"), "{}", doc.properties);
        assert!(!doc.properties.contains("hidden-"), "{}", doc.properties);
    }
    let releases: Vec<Release> = capability
        .client()
        .query(&format!(
            "SELECT release FROM {}",
            descriptor.sources.events
        ))
        .fetch_all()
        .await
        .expect("hidden column projection");
    assert!(!releases.is_empty());
    assert!(releases.iter().all(|row| row.release.is_none()));
    let who: Who = capability
        .client()
        .query("SELECT currentUser() AS user")
        .fetch_one()
        .await
        .expect("reader identity");
    assert_eq!(who.user, descriptor.user);
    assert!(
        capability
            .client()
            .query("SELECT properties FROM turmeric.events")
            .fetch_all::<Doc>()
            .await
            .is_err(),
        "the restricted credential cannot read the raw hidden JSON"
    );
    assert!(
        capability
            .client()
            .query("INSERT INTO turmeric.events (project_id, event) VALUES ('x', 'nope')")
            .execute()
            .await
            .is_err(),
        "the restricted credential is read-only"
    );
}

#[tokio::test]
async fn bootstrap_restricted_manifest_lifecycle_and_cutover() {
    let Some(db_url) = service("TURMERIC_DATABASE_URL") else {
        return;
    };
    let Some(ch_url) = service("TURMERIC_CLICKHOUSE_URL") else {
        return;
    };
    // Each test gets its own database so the all-project cutover cannot touch a
    // concurrent test's projects.
    let suffix = Uuid::new_v4().simple().to_string();
    let name = format!("tsync_{}", &suffix[..24]);
    let mut connector = sqlx::PgConnection::connect(&db_url)
        .await
        .expect("postgres");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut connector)
        .await
        .expect("create database");
    let mut isolated = url::Url::parse(&db_url).expect("database url");
    isolated.set_path(&name);
    let db_url = isolated.to_string();
    let control = Control::connect(&db_url).await.expect("control");
    control.migrate().await.expect("control migrations");
    let admin = turmeric_store::client(&ch_url, "default", "");
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("clickhouse schema");
    let config = config(&db_url, &ch_url);
    let dir = TempDir(std::env::temp_dir().join(format!("turmeric-sync-{suffix}")));
    std::fs::create_dir_all(&dir.0).unwrap();
    let manifest = dir.0.join("readers.json");

    let org = control
        .create_org(&format!("sync-{suffix}"), "Sync", &Actor::Platform)
        .await
        .expect("org");
    let ch_a = format!("synca{}", &suffix[..16]);
    let project_a = project(&control, org.id, "sync-a", &ch_a).await;
    let member = control
        .add_member(
            org.id,
            &format!("member-{suffix}"),
            "member@sync.test",
            Role::Member,
            &Actor::Platform,
        )
        .await
        .expect("member");
    let ch_b = format!("syncb{}", &suffix[..16]);
    let _project_b = project(&control, org.id, "sync-b", &ch_b).await;
    turmeric_store::insert_batch(
        &admin,
        &batch(&ch_a, "production", "production", "1.0.0"),
        &format!("a-{suffix}"),
        3650,
    )
    .await
    .expect("production event");
    turmeric_store::insert_batch(
        &admin,
        &batch(&ch_a, "staging", "staging", "2.0.0"),
        &format!("b-{suffix}"),
        3650,
    )
    .await
    .expect("staging event");

    let policy = control
        .create_access_policy(
            project_a.id,
            policy_value("production", &["event.secret-key"], &["events.release"]),
            &Actor::Platform,
        )
        .await
        .expect("policy");
    control
        .assign_access_policy(
            project_a.id,
            AccessSubject::Member(member.id),
            policy.id,
            &Actor::Platform,
        )
        .await
        .expect("assign");

    let ch = ch_a.as_str();
    let routine = [
        "bootstrap",
        "clickhouse-sync",
        "--project",
        ch,
        "--manifest",
        manifest.to_str().unwrap(),
    ];
    succeeded(&cli(&config.0, &routine));
    let mut cleanup = LifecycleCleanup {
        ch_url: ch_url.clone(),
        project: project_a.clone(),
        surfaces: Vec::new(),
    };
    cleanup.track(&document_surfaces(&manifest, ch));

    let document = ReaderManifest::load(&manifest).expect("versioned manifest");
    // The first run creates both the project reader and the restricted surface;
    // the project reader's password must be present.
    assert!(document.project_password(ch).is_some());
    let descriptors = document.restricted_descriptors(ch);
    assert_eq!(descriptors.len(), 1);
    let access = control
        .resolve_subject_access(project_a.id, AccessSubject::Member(member.id))
        .await
        .expect("effective access");
    let descriptor = restricted_descriptor(&admin, &project_a, &access)
        .await
        .expect("readiness")
        .expect("ready");
    assert_eq!(descriptors[0], descriptor);
    assert!(descriptor.sources.events.ends_with(".events"));
    let factory = ReaderFactory::mounted(&ch_url, &manifest).expect("mounted factory");
    let capability = factory
        .capability(&project_a, &access, Some(&descriptor))
        .expect("restricted capability");
    assert!(capability.is_restricted());
    assert_safe_reads(&capability, &descriptor, 1).await;
    assert!(
        factory.capability(&project_a, &access, None).is_err(),
        "a restricted context never falls back to the project reader"
    );
    let raw_project = factory
        .project_capability(ch)
        .expect("explicit project reader exists");
    assert!(
        raw_project
            .client()
            .query("SELECT properties FROM turmeric.events")
            .fetch_all::<Doc>()
            .await
            .is_ok(),
        "the project reader is the deliberate no-policy path for this project"
    );

    // The runtime API path acquires the same capability from the mounted
    // document alone. Its writer client is deliberately unusable, so any
    // fallback to the deployment writer, or any live native verification that
    // only an admin credential could perform, fails instead of passing here.
    let state = turmeric_api::AppState {
        control: control.clone(),
        sdk: None,
        clickhouse: Client::default().with_url("http://127.0.0.1:1"),
        readers: Some(ReaderFactory::mounted(&ch_url, &manifest).expect("api readers")),
        metrics: turmeric_telemetry::metrics(),
        objects: None,
        kek_lookup: None,
        nats: None,
        erasure_start: 0,
        erasure_end: 24 * 60,
        query_cache: turmeric_api::query_cache::Cache::new(),
        jwt_verifier: None,
        agent_runtime: None,
    };
    let principal = Principal::single_org(
        org.id,
        Actor::Member(member.id),
        Role::Member,
        vec![Scope::EventsRead],
        Some(project_a.id),
    );
    let api_capability = state
        .read_capability(&project_a, &principal)
        .await
        .expect("api restricted capability");
    assert_eq!(
        api_capability.descriptor().map(|ready| ready.user.as_str()),
        Some(descriptor.user.as_str())
    );
    assert_safe_reads(&api_capability, &descriptor, 1).await;
    let pre_revision = std::fs::read(&manifest).expect("pre-revision document");

    // Routine sync preserves every password and reasserts enforcement.
    let before_project = document.project_password(ch).unwrap().to_owned();
    let before_restricted = document
        .restricted_password_for_surface(ch, &descriptor.user)
        .unwrap()
        .to_owned();
    succeeded(&cli(&config.0, &routine));
    cleanup.track(&document_surfaces(&manifest, ch));
    let repeated = ReaderManifest::load(&manifest).expect("repeated manifest");
    assert_eq!(repeated.project_password(ch), Some(before_project.as_str()));
    assert_eq!(
        repeated.restricted_password_for_surface(ch, &descriptor.user),
        Some(before_restricted.as_str())
    );
    let repeated_descriptor =
        restricted_descriptor_present(&control, &admin, &project_a, member.id).await;
    assert_eq!(repeated_descriptor, descriptor);
    let repeated_capability = factory
        .capability(&project_a, &access, Some(&repeated_descriptor))
        .expect("repeated capability");
    assert_safe_reads(&repeated_capability, &repeated_descriptor, 1).await;

    // A policy revision changes the authority and the surface; the mounted
    // factory observes the new document without a restart, and the old
    // capability cannot deliver a result under the new authority.
    let updated = control
        .update_access_policy(
            project_a.id,
            policy.id,
            policy_value(
                "staging",
                &["event.secret-key", "person.ssn"],
                &["events.release"],
            ),
            &Actor::Platform,
        )
        .await
        .expect("update policy");
    assert!(updated.version > policy.version);
    let revised_access = control
        .resolve_subject_access(project_a.id, AccessSubject::Member(member.id))
        .await
        .expect("revised access");
    assert_ne!(revised_access.authority.id, access.authority.id);
    succeeded(&cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--project",
            ch,
            "--manifest",
            manifest.to_str().unwrap(),
            "--prune",
        ],
    ));
    cleanup.track(&document_surfaces(&manifest, ch));
    let revised_descriptor =
        restricted_descriptor_present(&control, &admin, &project_a, member.id).await;
    assert_ne!(revised_descriptor.user, descriptor.user);
    assert!(
        factory
            .capability(&project_a, &revised_access, Some(&descriptor))
            .is_err(),
        "the old descriptor is stale"
    );
    let revised_capability = factory
        .capability(&project_a, &revised_access, Some(&revised_descriptor))
        .expect("revised capability");
    assert_safe_reads(&revised_capability, &revised_descriptor, 1).await;
    assert!(
        capability.check(&revised_access).is_err(),
        "the old client cannot bypass the revised authority"
    );
    let revised_document = ReaderManifest::load(&manifest).expect("revised manifest");
    assert!(
        revised_document
            .restricted_descriptors(ch)
            .iter()
            .all(|entry| entry.authority_id != access.authority.id)
    );

    // A document still carrying the previous authority is stale for the
    // revised context: the API path answers 503 instead of falling back to the
    // project reader, while the explicit no-policy path still works.
    let revised_bytes = std::fs::read(&manifest).expect("revised document bytes");
    std::fs::write(&manifest, &pre_revision).unwrap();
    let stale = state
        .read_capability(&project_a, &principal)
        .await
        .expect_err("a stale restricted document has no ready descriptor");
    assert_eq!(stale.status_code().as_u16(), 503);
    assert_eq!(
        stale.detail(),
        "the project's restricted read surface is not ready"
    );
    assert!(state.project_reader(ch).is_ok());
    std::fs::write(&manifest, &revised_bytes).unwrap();

    // The pruned production surface's spend stays recorded in production.
    // This test owns a temporary fixture, so release it before the upgrade
    // scenarios to start from known capacity.
    release_test_materializations(&admin, &descriptor.user)
        .await
        .expect("release the pruned surface ledger");

    // A provisioner sanitizer upgrade is re-asserted in place before the
    // rotation below: the published surface keeps its name and descriptor,
    // and `--rotate` must not fail on the older expression or replace it.
    let surface_suffix = revised_descriptor
        .user
        .strip_prefix("turmeric_r_")
        .expect("surface prefix");
    let sanitizer = format!("trp_{surface_suffix}_p");
    admin
        .query(&format!(
            "ALTER TABLE turmeric.events MODIFY COLUMN {sanitizer} String \
             MATERIALIZED '{{}}' COMMENT 'turmeric-restricted:{}:previous'",
            revised_descriptor.user
        ))
        .execute()
        .await
        .expect("simulate the previous sanitizer expression");
    assert!(
        restricted_descriptor(&admin, &project_a, &revised_access)
            .await
            .expect("verify the stale surface")
            .is_none(),
        "the stale sanitizer expression is not ready"
    );

    // Rotation replaces both the project-reader and restricted passwords and
    // the same mounted factory observes them.
    let before_rotation = ReaderManifest::load(&manifest).expect("pre-rotation manifest");
    let before_project = before_rotation.project_password(ch).unwrap().to_owned();
    let before_restricted = before_rotation
        .restricted_password_for_surface(ch, &revised_descriptor.user)
        .unwrap()
        .to_owned();
    succeeded(&cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--rotate",
            "--project",
            ch,
            "--manifest",
            manifest.to_str().unwrap(),
        ],
    ));
    cleanup.track(&document_surfaces(&manifest, ch));
    let rotated = ReaderManifest::load(&manifest).expect("rotated manifest");
    assert_ne!(rotated.project_password(ch), Some(before_project.as_str()));
    assert_ne!(
        rotated.restricted_password_for_surface(ch, &revised_descriptor.user),
        Some(before_restricted.as_str())
    );
    let rotated_descriptor =
        restricted_descriptor_present(&control, &admin, &project_a, member.id).await;
    let rotated_capability = factory
        .capability(&project_a, &revised_access, Some(&rotated_descriptor))
        .expect("rotated capability");
    assert_safe_reads(&rotated_capability, &rotated_descriptor, 1).await;
    assert_eq!(
        rotated_descriptor.user, revised_descriptor.user,
        "the in-place upgrade keeps the surface name"
    );
    #[derive(Row, Deserialize)]
    struct SanitizerState {
        default_kind: String,
        comment: String,
    }
    let sanitizer_state: SanitizerState = admin
        .query(
            "SELECT default_kind, comment FROM system.columns \
             WHERE database = 'turmeric' AND table = 'events' AND name = ?",
        )
        .bind(&sanitizer)
        .fetch_one()
        .await
        .expect("the upgraded sanitizer column");
    assert_eq!(sanitizer_state.default_kind, "MATERIALIZED");
    assert!(
        sanitizer_state.comment.ends_with(":ready"),
        "the upgraded sanitizer is ready: {}",
        sanitizer_state.comment
    );
    assert!(
        revised_capability.check(&revised_access).is_err(),
        "a rotated document invalidates the already-issued client"
    );

    // A sanitizer expression change keeps the native surface and credential
    // but advances the enforcement revision. Simulate a real pre-upgrade
    // surface: the previous person expression is already materialized into
    // the profile parts inserted below, so MODIFY COLUMN alone would not
    // recompute them. Helen's newest profile hides every key; Iris's newest
    // profile is raw empty, so the documented nonempty fallback applies.
    let person_sanitizer = format!("trp_{surface_suffix}_pp");
    let current_person_expression = column_expression(&admin, &person_sanitizer).await;
    let previous_person_expression = without_snapshot_presence(&current_person_expression);
    admin
        .query(&format!(
            "ALTER TABLE turmeric.events MODIFY COLUMN {person_sanitizer} String \
             MATERIALIZED {previous_person_expression} COMMENT 'turmeric-restricted:{}:previous'",
            rotated_descriptor.user
        ))
        .execute()
        .await
        .expect("simulate the previous person sanitizer expression");
    insert_profile(
        &admin,
        ch,
        "sync-helen",
        "2026-11-01T11:00:00Z",
        json!({"plan": "pro"}),
    )
    .await;
    insert_profile(
        &admin,
        ch,
        "sync-helen",
        "2026-11-01T13:00:00Z",
        json!({"ssn": "SSN-H"}),
    )
    .await;
    insert_profile(
        &admin,
        ch,
        "sync-iris",
        "2026-11-01T13:30:00Z",
        json!({"plan": "free"}),
    )
    .await;
    insert_profile(&admin, ch, "sync-iris", "2026-11-01T14:00:00Z", json!({})).await;
    assert_eq!(
        latest_profile(&admin, ch, &person_sanitizer, "sync-helen").await,
        "{}",
        "the previous expression stored no nonempty marker for a hidden-only profile"
    );
    assert_eq!(
        latest_profile(&admin, ch, &person_sanitizer, "sync-iris").await,
        "{}",
        "a raw empty profile stores exactly the empty document"
    );

    // A real pre-upgrade manifest carries enforcement revision 5. It loads
    // and keeps the credential, but publishes no ready descriptor: the stored
    // person values were computed by the previous expression.
    let current_document = String::from_utf8(std::fs::read(&manifest).expect("current document"))
        .expect("utf8 document");
    let pre_upgrade_document = current_document.replace(
        &format!("\"schema_revision\":{RESTRICTED_SCHEMA_REVISION},"),
        "\"schema_revision\":5,",
    );
    assert_ne!(pre_upgrade_document, current_document);
    std::fs::write(&manifest, &pre_upgrade_document).expect("pre-upgrade document");
    let legacy = ReaderManifest::load(&manifest).expect("pre-upgrade document loads");
    assert!(
        legacy
            .restricted_password_for_surface(ch, &rotated_descriptor.user)
            .is_some(),
        "the pre-upgrade entry keeps the surface's password"
    );
    assert!(
        factory.published_descriptor(ch, &revised_access).is_none(),
        "a pre-upgrade entry never publishes a ready descriptor"
    );
    assert!(
        restricted_descriptor(&admin, &project_a, &revised_access)
            .await
            .expect("verify the pre-upgrade surface")
            .is_none(),
        "a changed expression is not ready before its backfill"
    );
    let refusal = state
        .read_capability(&project_a, &principal)
        .await
        .expect_err("the API refuses the pre-upgrade document");
    assert_eq!(refusal.status_code().as_u16(), 503);

    // The required backfill also pays for a full-table rewrite. Exhaust the
    // rolling ledger and the sync refuses before touching the column; the
    // pre-upgrade manifest, credential and stored values stay unchanged.
    admin
        .query(
            "INSERT INTO turmeric_internal.sanitizer_materializations \
             (project_id, surface, at) VALUES (?, ?, now())",
        )
        .bind(ch)
        .bind(&rotated_descriptor.user)
        .execute()
        .await
        .expect("fill the project's materialization budget");
    let refused = cli(&config.0, &routine);
    assert!(
        !refused.status.success(),
        "the capacity-limited sync must refuse"
    );
    let refused_text = String::from_utf8_lossy(&refused.stderr);
    assert!(
        refused_text.contains("sanitizer materialization budget exhausted"),
        "{refused_text}"
    );
    assert_eq!(
        std::fs::read(&manifest).expect("refused manifest bytes"),
        pre_upgrade_document.as_bytes(),
        "a refused sync does not republish a descriptor"
    );
    assert_eq!(
        column_expression(&admin, &person_sanitizer).await,
        previous_person_expression,
        "a refused sync rewrites nothing"
    );
    assert_eq!(
        latest_profile(&admin, ch, &person_sanitizer, "sync-helen").await,
        "{}",
        "the refused sync leaves the previous stored values"
    );

    // With room in the ledger, the same routine sync backfills every part,
    // republishes the current enforcement revision and keeps the credential.
    release_test_materializations(&admin, &rotated_descriptor.user)
        .await
        .expect("release the fixture's exhausted budget");
    let before_upgrade = ReaderManifest::load(&manifest).expect("document before the upgrade");
    succeeded(&cli(&config.0, &routine));
    let upgraded = ReaderManifest::load(&manifest).expect("upgraded manifest");
    assert_eq!(
        upgraded.restricted_password_for_surface(ch, &rotated_descriptor.user),
        before_upgrade.restricted_password_for_surface(ch, &rotated_descriptor.user),
        "an expression backfill rewrites no credential"
    );
    let upgraded_descriptor =
        restricted_descriptor_present(&control, &admin, &project_a, member.id).await;
    assert_eq!(upgraded_descriptor.user, rotated_descriptor.user);
    assert_eq!(
        upgraded_descriptor.schema_revision,
        RESTRICTED_SCHEMA_REVISION
    );
    assert!(
        upgraded
            .restricted_descriptors(ch)
            .iter()
            .any(|descriptor| descriptor.schema_revision == RESTRICTED_SCHEMA_REVISION),
        "the republished entry carries the current enforcement revision"
    );
    assert_eq!(
        column_expression(&admin, &person_sanitizer).await,
        current_person_expression,
        "the ready column carries the current expression"
    );
    assert_eq!(
        latest_profile(&admin, ch, &person_sanitizer, "sync-helen").await,
        "{ }",
        "the current expression keeps a nonempty marker for a hidden-only profile"
    );
    assert_eq!(
        latest_profile(&admin, ch, &person_sanitizer, "sync-iris").await,
        "{}",
        "a raw empty profile still stores the empty document"
    );
    let upgraded_capability = factory
        .capability(&project_a, &revised_access, Some(&upgraded_descriptor))
        .expect("the upgraded surface stays selectable");
    assert_safe_reads(&upgraded_capability, &upgraded_descriptor, 5).await;
    let helen = restricted_latest_profile(
        &upgraded_capability,
        &upgraded_descriptor.sources.events,
        "sync-helen",
    )
    .await;
    assert!(
        !helen.contains("plan") && !helen.contains("SSN-"),
        "the newest hidden-only profile wins without exposing the hidden key: {helen}"
    );
    let iris = restricted_latest_profile(
        &upgraded_capability,
        &upgraded_descriptor.sources.events,
        "sync-iris",
    )
    .await;
    assert!(
        iris.contains("\"plan\":\"free\"") && !iris.contains("SSN-"),
        "a raw empty newest profile still falls back to the older visible profile: {iris}"
    );

    // The interrupted rewrite must be reachable as a FIRST upgrade: the
    // pending marker is written and the ledger charged while the persisted
    // values still come from the previous expression and the legacy
    // revision-5 mount is the only document. Re-drift the person sanitizer,
    // seed a second pre-upgrade profile pair and mount the legacy document.
    let ready_comment = column_comment(&admin, &person_sanitizer).await;
    let pending_comment = ready_comment
        .strip_suffix(":ready")
        .expect("ready sanitizer comment");
    admin
        .query(&format!(
            "ALTER TABLE turmeric.events MODIFY COLUMN {person_sanitizer} String \
             MATERIALIZED {previous_person_expression} COMMENT 'turmeric-restricted:{}:previous'",
            rotated_descriptor.user
        ))
        .execute()
        .await
        .expect("re-drift the person sanitizer to the previous expression");
    insert_profile(
        &admin,
        ch,
        "sync-helen2",
        "2026-11-02T11:00:00Z",
        json!({"plan": "pro"}),
    )
    .await;
    insert_profile(
        &admin,
        ch,
        "sync-helen2",
        "2026-11-02T13:00:00Z",
        json!({"ssn": "SSN-H2"}),
    )
    .await;
    insert_profile(
        &admin,
        ch,
        "sync-iris2",
        "2026-11-02T13:30:00Z",
        json!({"plan": "free"}),
    )
    .await;
    insert_profile(&admin, ch, "sync-iris2", "2026-11-02T14:00:00Z", json!({})).await;
    assert_eq!(
        latest_profile(&admin, ch, &person_sanitizer, "sync-helen2").await,
        "{}",
        "the previous expression again stores no nonempty marker"
    );
    assert_eq!(
        latest_profile(&admin, ch, &person_sanitizer, "sync-iris2").await,
        "{}",
        "a raw empty profile again stores the empty document"
    );
    let upgraded_document = String::from_utf8(std::fs::read(&manifest).expect("upgraded document"))
        .expect("utf8 document");
    let legacy_again = upgraded_document.replace(
        &format!("\"schema_revision\":{RESTRICTED_SCHEMA_REVISION},"),
        "\"schema_revision\":5,",
    );
    assert_ne!(legacy_again, upgraded_document);
    std::fs::write(&manifest, &legacy_again).expect("second pre-upgrade document");
    assert!(
        factory.published_descriptor(ch, &revised_access).is_none(),
        "the legacy revision again publishes no ready descriptor"
    );

    // The interrupted first upgrade: the attempt paid the ledger, applied the
    // current expression with its exact pending marker, and stopped before
    // the backfill. Existing parts keep the previous expression's values,
    // so nothing current can be served from this surface yet.
    admin
        .query(&format!(
            "ALTER TABLE turmeric.events MODIFY COLUMN {person_sanitizer} String \
             MATERIALIZED {current_person_expression} COMMENT '{pending_comment}'"
        ))
        .execute()
        .await
        .expect("simulate the interrupted first person backfill");
    admin
        .query(
            "INSERT INTO turmeric_internal.sanitizer_materializations \
             (project_id, surface, at) VALUES (?, ?, now())",
        )
        .bind(ch)
        .bind(&rotated_descriptor.user)
        .execute()
        .await
        .expect("record the interrupted attempt's reservation");
    admin
        .query(
            "INSERT INTO turmeric_internal.sanitizer_materializations \
             (project_id, surface, at) SELECT ?, ?, now() FROM numbers(3)",
        )
        .bind(ch)
        .bind(&rotated_descriptor.user)
        .execute()
        .await
        .expect("exhaust the rest of the project's budget");
    let reserved: u64 = admin
        .query(
            "SELECT count() AS n FROM turmeric_internal.sanitizer_materializations \
             WHERE project_id = ? AND surface = ?",
        )
        .bind(ch)
        .bind(&rotated_descriptor.user)
        .fetch_one::<Count>()
        .await
        .expect("ledger rows while the upgrade is pending")
        .n;
    assert!(
        reserved >= 4,
        "the project's budget is exhausted: {reserved}"
    );
    assert_eq!(
        latest_profile(&admin, ch, &person_sanitizer, "sync-helen2").await,
        "{}",
        "the interrupted rewrite backfills nothing yet"
    );
    assert_eq!(
        std::fs::read(&manifest).expect("pending manifest bytes"),
        legacy_again.as_bytes(),
        "the interrupted upgrade never republished a descriptor"
    );
    assert!(
        restricted_descriptor(&admin, &project_a, &revised_access)
            .await
            .expect("verify the pending surface")
            .is_none(),
        "a pending expression is not ready"
    );
    let pending_refusal = state
        .read_capability(&project_a, &principal)
        .await
        .expect_err("the API refuses the pending pre-upgrade document");
    assert_eq!(pending_refusal.status_code().as_u16(), 503);
    assert!(
        state.project_reader(ch).is_ok(),
        "the refusal is not a missing project fallback"
    );
    let pending_password = ReaderManifest::load(&manifest)
        .expect("pending document loads")
        .restricted_password_for_surface(ch, &rotated_descriptor.user)
        .unwrap()
        .to_owned();

    // Resume against the reservation the interrupted attempt already made:
    // the ledger is exhausted, so a second charge would refuse. The resume
    // backfills every part, republishes the current revision and keeps the
    // native surface and credential.
    succeeded(&cli(&config.0, &routine));
    let after_resume: u64 = admin
        .query(
            "SELECT count() AS n FROM turmeric_internal.sanitizer_materializations \
             WHERE project_id = ? AND surface = ?",
        )
        .bind(ch)
        .bind(&rotated_descriptor.user)
        .fetch_one::<Count>()
        .await
        .expect("ledger rows after the resumed upgrade")
        .n;
    assert_eq!(
        after_resume, reserved,
        "the resumed rewrite charges no second materialization"
    );
    let resumed = restricted_descriptor_present(&control, &admin, &project_a, member.id).await;
    assert_eq!(resumed.schema_revision, RESTRICTED_SCHEMA_REVISION);
    assert_eq!(
        resumed.user, rotated_descriptor.user,
        "the resumed upgrade keeps the native surface"
    );
    assert_eq!(
        ReaderManifest::load(&manifest)
            .expect("resumed manifest")
            .restricted_password_for_surface(ch, &rotated_descriptor.user),
        Some(pending_password.as_str()),
        "the resumed upgrade rewrites no credential"
    );
    assert_eq!(
        column_comment(&admin, &person_sanitizer).await,
        ready_comment,
        "the interrupted first upgrade resumes and becomes ready"
    );
    assert_eq!(
        latest_profile(&admin, ch, &person_sanitizer, "sync-helen2").await,
        "{ }",
        "the current expression keeps a nonempty marker for a hidden-only profile"
    );
    assert_eq!(
        latest_profile(&admin, ch, &person_sanitizer, "sync-iris2").await,
        "{}",
        "a raw empty profile still stores the empty document"
    );
    assert_safe_reads(&upgraded_capability, &resumed, 9).await;
    let helen2 =
        restricted_latest_profile(&upgraded_capability, &resumed.sources.events, "sync-helen2")
            .await;
    assert!(
        !helen2.contains("plan") && !helen2.contains("SSN-"),
        "the newest hidden-only profile wins without exposing the hidden key: {helen2}"
    );
    let iris2 =
        restricted_latest_profile(&upgraded_capability, &resumed.sources.events, "sync-iris2")
            .await;
    assert!(
        iris2.contains("\"plan\":\"free\"") && !iris2.contains("SSN-"),
        "a raw empty newest profile still falls back to the older visible profile: {iris2}"
    );
    release_test_materializations(&admin, &rotated_descriptor.user)
        .await
        .expect("refund the resumed ledger");

    // A missing enforcement object makes the surface unready. The canonical
    // path has no descriptor to hand the factory, so no restricted read is
    // issued and no project/writer fallback exists. Routine sync re-asserts the
    // drifted object and the same mounted factory serves it again.
    admin
        .query(&format!(
            "DROP VIEW IF EXISTS {}.events",
            rotated_descriptor.user
        ))
        .execute()
        .await
        .expect("drop surface view");
    assert!(
        restricted_descriptor(&admin, &project_a, &revised_access)
            .await
            .expect("readiness")
            .is_none(),
        "a partial surface is never ready"
    );
    assert!(
        factory
            .capability(&project_a, &revised_access, None)
            .is_err(),
        "an unready restricted context has no project-reader fallback"
    );
    succeeded(&cli(&config.0, &routine));
    cleanup.track(&document_surfaces(&manifest, ch));
    let ready = restricted_descriptor_present(&control, &admin, &project_a, member.id).await;
    assert_eq!(ready.authority_id, revised_access.authority.id);
    let repaired_capability = factory
        .capability(&project_a, &revised_access, Some(&ready))
        .expect("repaired capability");
    assert_safe_reads(&repaired_capability, &ready, 9).await;

    // An unrelated project keeps working while the first project's credential
    // is replaced, removed or malformed.
    succeeded(&cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--project",
            &ch_b,
            "--manifest",
            manifest.to_str().unwrap(),
        ],
    ));
    let document = ReaderManifest::load(&manifest).expect("manifest with both projects");
    assert!(document.project_password(&ch_b).is_some());
    let other = factory
        .project_capability(&ch_b)
        .expect("other project reader");
    assert_eq!(
        other
            .client()
            .query("SELECT toUInt64(1) AS n")
            .fetch_one::<Count>()
            .await
            .expect("other project query")
            .n,
        1
    );
    let valid_bytes = std::fs::read(&manifest).expect("valid manifest");
    std::fs::write(&manifest, b"{ not json").unwrap();
    assert!(factory.project_capability(&ch_b).is_err());
    assert!(
        factory
            .capability(&project_a, &revised_access, Some(&ready))
            .is_err()
    );
    std::fs::write(&manifest, " ".repeat(MAX_MANIFEST_BYTES + 1)).unwrap();
    assert!(factory.project_capability(&ch_b).is_err());
    std::fs::remove_file(&manifest).unwrap();
    assert!(factory.project_capability(&ch_b).is_err());
    std::fs::write(&manifest, &valid_bytes).unwrap();
    factory
        .project_capability(&ch_b)
        .expect("other project after restore");
    let restored = ReaderManifest::load(&manifest).expect("restored manifest");
    let restored_descriptor =
        restricted_descriptor_present(&control, &admin, &project_a, member.id).await;
    assert!(restored.project_password(ch).is_some());
    restored
        .restricted_descriptors(ch)
        .iter()
        .any(|entry| entry.authority_id == restored_descriptor.authority_id)
        .then_some(())
        .expect("restored restricted entry");
    factory
        .capability(&project_a, &revised_access, Some(&restored_descriptor))
        .expect("restored capability");

    // An existing unversioned deployment is rejected with an actionable
    // cutover; the explicit all-project cutover replaces it with version 2.
    let legacy = dir.0.join("legacy-readers.json");
    let legacy_password = ReaderManifest::load(&manifest)
        .expect("current manifest")
        .project_password(&ch_b)
        .expect("project B password")
        .to_owned();
    std::fs::write(
        &legacy,
        format!("{{\"projects\":{{\"{ch_b}\":{{\"password\":\"{legacy_password}\"}}}}}}"),
    )
    .unwrap();
    let refused = cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--project",
            &ch_b,
            "--manifest",
            legacy.to_str().unwrap(),
        ],
    );
    assert!(!refused.status.success());
    let refused_text = String::from_utf8_lossy(&refused.stderr);
    assert!(refused_text.contains("cutover"), "{refused_text}");
    assert!(!refused_text.contains(&legacy_password), "{refused_text}");
    succeeded(&cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--cutover",
            "--manifest",
            legacy.to_str().unwrap(),
        ],
    ));
    let cutover = ReaderManifest::load(&legacy).expect("version 2 after cutover");
    assert!(cutover.project_password(ch).is_some());
    assert!(cutover.project_password(&ch_b).is_some());
    let cutover_access = control
        .resolve_subject_access(project_a.id, AccessSubject::Member(member.id))
        .await
        .expect("cutover access");
    let cutover_descriptor = restricted_descriptor(&admin, &project_a, &cutover_access)
        .await
        .expect("readiness")
        .expect("ready");
    let cutover_factory = ReaderFactory::mounted(&ch_url, &legacy).expect("cutover factory");
    let cutover_capability = cutover_factory
        .capability(&project_a, &cutover_access, Some(&cutover_descriptor))
        .expect("cutover capability");
    assert_safe_reads(&cutover_capability, &cutover_descriptor, 9).await;

    // The pre-cutover project credential is retired by the same rotation.
    let stale = factory
        .project_capability(&ch_b)
        .expect("old manifest still parses");
    let stale_read = stale
        .client()
        .query("SELECT toUInt64(1) AS n")
        .fetch_one::<Count>()
        .await;
    assert!(
        stale_read.is_err(),
        "the cutover replaced the native project credential"
    );

    // The sanitizer columns are materialized on the shared events table for
    // every later insert. Retire this test's surface so the rest of the suite
    // does not pay that cost (or inherit the cluster-wide column budget).
    deprovision_restricted_descriptor(&admin, &project_a, &cutover_descriptor)
        .await
        .expect("retire the lifecycle surface");
    release_test_materializations(&admin, &cutover_descriptor.user)
        .await
        .expect("refund the lifecycle ledger");
}

/// At the eight-surface ceiling a same-authority schema-revision change cannot
/// provision its replacement: the surface being replaced still holds its
/// native slot, so the routine sync fails closed with a capacity refusal and
/// creates no ninth user. The prior-layout surface is staged by the test
/// because only a previous release's provisioner can build one; its manifest
/// entry carries the same authority with the previous `schema_revision`.
/// `--withdraw-stale` unpublishes that surface and records it for pruning;
/// `--prune` then deletes its native objects, after which the next routine run
/// provisions and publishes the new layout and its credential serves exactly
/// the permitted rows.
#[tokio::test]
async fn staged_withdrawal_replaces_a_surface_at_the_ceiling() {
    let Some(db_url) = service("TURMERIC_DATABASE_URL") else {
        return;
    };
    let Some(ch_url) = service("TURMERIC_CLICKHOUSE_URL") else {
        return;
    };
    let suffix = Uuid::new_v4().simple().to_string();
    let name = format!("twdw_{}", &suffix[..24]);
    let mut connector = sqlx::PgConnection::connect(&db_url)
        .await
        .expect("postgres");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut connector)
        .await
        .expect("create database");
    let mut isolated = url::Url::parse(&db_url).expect("database url");
    isolated.set_path(&name);
    let db_url = isolated.to_string();
    let control = Control::connect(&db_url).await.expect("control");
    control.migrate().await.expect("control migrations");
    let admin = turmeric_store::client(&ch_url, "default", "");
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("clickhouse schema");
    let config = config(&db_url, &ch_url);
    let dir = TempDir(std::env::temp_dir().join(format!("turmeric-withdraw-{suffix}")));
    std::fs::create_dir_all(&dir.0).unwrap();
    let manifest = dir.0.join("readers.json");

    let org = control
        .create_org(&format!("withdraw-{suffix}"), "Withdraw", &Actor::Platform)
        .await
        .expect("org");
    let ch_a = format!("synw{}", &suffix[..16]);
    let project_a = project(&control, org.id, "withdraw-a", &ch_a).await;
    // A second project in the same org, synced on its own, proves the ceiling
    // refusal and the staged cutover churn nothing outside project A.
    let ch_b = format!("synx{}", &suffix[..16]);
    let project_b = project(&control, org.id, "withdraw-b", &ch_b).await;
    let member_b = control
        .add_member(
            org.id,
            &format!("member-{suffix}-b"),
            "b@withdraw.test",
            Role::Member,
            &Actor::Platform,
        )
        .await
        .expect("member");
    let policy_b = control
        .create_access_policy(
            project_b.id,
            policy_value("env0", &[], &[]),
            &Actor::Platform,
        )
        .await
        .expect("policy");
    control
        .assign_access_policy(
            project_b.id,
            AccessSubject::Member(member_b.id),
            policy_b.id,
            &Actor::Platform,
        )
        .await
        .expect("assign");
    // Eight restricted contexts fill project A's surface ceiling. Each filters
    // a distinct environment and hides nothing, so no sanitizer materialization
    // is involved: what is under test is the count of native surfaces.
    let mut members = Vec::new();
    for index in 0..8u32 {
        let member = control
            .add_member(
                org.id,
                &format!("member-{suffix}-{index}"),
                &format!("m{index}@withdraw.test"),
                Role::Member,
                &Actor::Platform,
            )
            .await
            .expect("member");
        let policy = control
            .create_access_policy(
                project_a.id,
                policy_value(&format!("env{index}"), &[], &[]),
                &Actor::Platform,
            )
            .await
            .expect("policy");
        control
            .assign_access_policy(
                project_a.id,
                AccessSubject::Member(member.id),
                policy.id,
                &Actor::Platform,
            )
            .await
            .expect("assign");
        members.push(member.id);
    }
    // `batch` stamps a fixed 2026-11-01 ts and insert_batch's fourth argument
    // is retention days, so a short retention TTL-expires the rows before any
    // read; 30 days is what the lifecycle test uses.
    for copy in 0..3u32 {
        turmeric_store::insert_batch(
            &admin,
            &batch(&ch_a, "pageview", "env0", "1.0.0"),
            &format!("w-{suffix}-{copy}"),
            3650,
        )
        .await
        .expect("env0 events");
    }

    // Project B first, so its published credential is the one the ceiling
    // refusal and the staged cutover must leave untouched.
    succeeded(&cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--project",
            &ch_b,
            "--manifest",
            manifest.to_str().unwrap(),
        ],
    ));
    let mut cleanup_b = LifecycleCleanup {
        ch_url: ch_url.clone(),
        project: project_b.clone(),
        surfaces: Vec::new(),
    };
    cleanup_b.track(&document_surfaces(&manifest, &ch_b));
    let b_descriptor =
        restricted_descriptor_present(&control, &admin, &project_b, member_b.id).await;
    let b_password = ReaderManifest::load(&manifest)
        .expect("project B document")
        .restricted_password_for_surface(&ch_b, &b_descriptor.user)
        .expect("project B's restricted credential")
        .to_owned();

    let ch = ch_a.as_str();
    let routine = [
        "bootstrap",
        "clickhouse-sync",
        "--project",
        ch,
        "--manifest",
        manifest.to_str().unwrap(),
    ];
    succeeded(&cli(&config.0, &routine));
    let mut cleanup = LifecycleCleanup {
        ch_url: ch_url.clone(),
        project: project_a.clone(),
        surfaces: Vec::new(),
    };
    let published = document_surfaces(&manifest, ch);
    assert_eq!(published.len(), 8, "every context gets its own surface");
    cleanup.track(&published);
    let published_names: Vec<&str> = published
        .iter()
        .map(|descriptor| descriptor.user.as_str())
        .collect();
    assert_eq!(
        native_count(&admin, "system.users", &published_names).await,
        8,
        "the routine sync published eight native users"
    );
    assert_eq!(
        native_count(&admin, "system.databases", &published_names).await,
        8,
        "the routine sync published eight native databases"
    );
    // Member 0's current-layout surface. The document is keyed by authority,
    // so its first entry is not necessarily this member's.
    let access = control
        .resolve_subject_access(project_a.id, AccessSubject::Member(members[0]))
        .await
        .expect("effective access");
    let current = published
        .iter()
        .find(|descriptor| descriptor.authority_id == access.authority.id)
        .expect("member 0's surface is published")
        .clone();
    assert_eq!(current.schema_revision, RESTRICTED_SCHEMA_REVISION);
    let prior_password = ReaderManifest::load(&manifest)
        .expect("published document")
        .restricted_password_for_surface(ch, &current.user)
        .expect("member 0's credential is published")
        .to_owned();
    let others: Vec<String> = published
        .iter()
        .filter(|descriptor| descriptor.user != current.user)
        .map(|descriptor| descriptor.user.clone())
        .collect();
    assert_eq!(others.len(), 7);
    let other_passwords: Vec<String> = {
        let document = ReaderManifest::load(&manifest).expect("published document");
        others
            .iter()
            .map(|user| {
                document
                    .restricted_password_for_surface(ch, user)
                    .expect("the other seven credentials are published")
                    .to_owned()
            })
            .collect()
    };

    // The prior layout, staged without touching the policy: the same authority
    // at the previous schema revision under a different username. The ceiling
    // counts native users and databases whose name starts with `turmeric_r_`
    // plus this project's prefix, so the prior username keeps another surface
    // of this project's stem and replaces only the trailing identity suffix.
    let stem_len = current.user.len() - 12;
    let prior_user = format!("{}priorlayout1", &current.user[..stem_len]);
    let mut prior = current.clone();
    prior.schema_revision = RESTRICTED_SCHEMA_REVISION - 1;
    prior.user = prior_user.clone();
    prior.sources.events = format!("{prior_user}.events");
    prior.sources.replay = format!("{prior_user}.replay_index");
    deprovision_restricted_descriptor(&admin, &project_a, &current)
        .await
        .expect("drop member 0's current-layout surface");
    admin
        .query(&format!("CREATE USER {prior_user}"))
        .execute()
        .await
        .expect("stage the prior-layout user");
    admin
        .query(&format!("CREATE DATABASE {prior_user}"))
        .execute()
        .await
        .expect("stage the prior-layout database");
    let mut staged = ReaderManifest::load(&manifest).expect("published document");
    staged
        .set_restricted(&prior, &prior_password)
        .expect("publish the prior layout over the same authority");
    staged.write(&manifest).expect("write the staged document");
    cleanup.track(std::slice::from_ref(&prior));
    let staged_surfaces = document_surfaces(&manifest, ch);
    assert!(
        staged_surfaces.iter().any(|descriptor| {
            descriptor.user == prior_user
                && descriptor.authority_id == access.authority.id
                && descriptor.schema_revision == RESTRICTED_SCHEMA_REVISION - 1
        }),
        "the manifest publishes the prior layout for member 0's authority: {staged_surfaces:?}"
    );
    assert!(
        !user_exists(&admin, &current.user).await,
        "member 0's current-layout user was dropped"
    );
    let staged_names: Vec<&str> = staged_surfaces
        .iter()
        .map(|descriptor| descriptor.user.as_str())
        .collect();
    assert_eq!(
        native_count(&admin, "system.users", &staged_names).await,
        8,
        "staging replaced a surface instead of adding one"
    );
    assert_eq!(
        native_count(&admin, "system.databases", &staged_names).await,
        8
    );

    // The routine run refuses: the prior-layout surface still holds its slot,
    // and the ceiling counts native objects, not credentials.
    let refused = cli(&config.0, &routine);
    assert!(
        !refused.status.success(),
        "a project at the ceiling must refuse the replacement"
    );
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("ceiling") || stderr.contains("capacity"),
        "{stderr}"
    );
    assert_eq!(
        native_count(&admin, "system.users", &staged_names).await,
        8,
        "the refusal created no ninth native user"
    );
    assert_eq!(
        native_count(&admin, "system.databases", &staged_names).await,
        8,
        "the refusal created no ninth native database"
    );
    assert!(
        document_surfaces(&manifest, ch)
            .iter()
            .any(|descriptor| descriptor.user == prior_user),
        "the failed run left the prior-layout credential published"
    );
    let unchanged = ReaderManifest::load(&manifest).expect("refused document");
    for (user, password) in others.iter().zip(&other_passwords) {
        assert_eq!(
            unchanged.restricted_password_for_surface(ch, user),
            Some(password.as_str()),
            "the refusal changed {user}'s credential"
        );
    }
    assert_eq!(
        unchanged.restricted_password_for_surface(&ch_b, &b_descriptor.user),
        Some(b_password.as_str()),
        "the refusal changed project B's credential"
    );

    // The withdrawal unpublishes the prior layout and retires it, deleting
    // nothing: all eight native objects survive, so the slot stays held until
    // the prune frees it.
    succeeded(&cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--project",
            ch,
            "--manifest",
            manifest.to_str().unwrap(),
            "--withdraw-stale",
        ],
    ));
    assert!(
        !document_surfaces(&manifest, ch)
            .iter()
            .any(|descriptor| descriptor.user == prior_user),
        "the withdrawal unpublished the prior layout"
    );
    let withdrawn = ReaderManifest::load(&manifest).expect("published withdrawal");
    let retired = withdrawn.retired_descriptors();
    assert!(
        retired.iter().any(|descriptor| {
            descriptor.user == prior_user
                && descriptor.authority_revision == access.authority.revision
                && descriptor.restriction_digest.len() == 64
        }),
        "the retired queue keeps the prior surface, keyed by its username: {retired:?}"
    );
    assert!(
        !std::fs::read_to_string(&manifest)
            .expect("manifest text")
            .contains(&prior_password),
        "the withdrawn document no longer carries the prior password"
    );
    assert_eq!(
        native_count(&admin, "system.users", &staged_names).await,
        8,
        "the withdrawal deleted no native user"
    );
    assert_eq!(
        native_count(&admin, "system.databases", &staged_names).await,
        8,
        "the withdrawal deleted no native database"
    );

    // An interrupted prune leaves that state untouched and retryable.
    let interrupted = cli_with(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--project",
            ch,
            "--manifest",
            manifest.to_str().unwrap(),
            "--prune",
        ],
        &[("TURMERIC_TEST_FAIL_DEPROVISION", "1")],
    );
    assert!(!interrupted.status.success(), "the armed prune must fail");
    assert!(
        ReaderManifest::load(&manifest)
            .expect("interrupted document")
            .retired_descriptors()
            .iter()
            .any(|descriptor| descriptor.user == prior_user),
        "the failed prune kept the retired entry"
    );
    assert!(
        !std::fs::read_to_string(&manifest)
            .expect("manifest text")
            .contains(&prior_password),
        "the withdrawn document no longer carries the prior password"
    );
    assert_eq!(
        native_count(&admin, "system.users", &staged_names).await,
        8,
        "the withdrawal deleted no native user"
    );
    assert_eq!(
        native_count(&admin, "system.databases", &staged_names).await,
        8,
        "the withdrawal deleted no native database"
    );

    // The retry still provisions before it prunes, and member 0's
    // replacement cannot fit until the prune frees the prior slot, so the
    // run reports that refusal and frees the slot in the same invocation.
    let freed = cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--project",
            ch,
            "--manifest",
            manifest.to_str().unwrap(),
            "--prune",
        ],
    );
    assert!(
        !freed.status.success(),
        "the retrying run still cannot provision into the held slot"
    );
    assert!(
        ReaderManifest::load(&manifest)
            .expect("pruned document")
            .retired_descriptors()
            .iter()
            .all(|descriptor| descriptor.user != prior_user),
        "the retried prune removed the retired entry"
    );
    assert!(
        !user_exists(&admin, &prior_user).await,
        "prune deleted the prior-layout user"
    );
    assert_eq!(
        native_count(
            &admin,
            "system.databases",
            std::slice::from_ref(&prior_user.as_str())
        )
        .await,
        0,
        "prune deleted the prior-layout database"
    );
    let survivors: Vec<&str> = others.iter().map(String::as_str).collect();
    assert_eq!(native_count(&admin, "system.users", &survivors).await, 7);
    assert_eq!(
        native_count(&admin, "system.databases", &survivors).await,
        7
    );
    for (user, password) in others.iter().zip(&other_passwords) {
        assert!(user_exists(&admin, user).await, "{user} was pruned");
        assert_eq!(
            ReaderManifest::load(&manifest)
                .expect("pruned document")
                .restricted_password_for_surface(ch, user),
            Some(password.as_str()),
            "the prune changed {user}'s credential"
        );
    }

    // The routine run provisions and publishes the current layout.
    succeeded(&cli(&config.0, &routine));
    cleanup.track(&document_surfaces(&manifest, ch));
    let descriptor = restricted_descriptor_present(&control, &admin, &project_a, members[0]).await;
    assert!(user_exists(&admin, &descriptor.user).await);
    assert_eq!(descriptor.schema_revision, RESTRICTED_SCHEMA_REVISION);
    assert!(
        document_surfaces(&manifest, ch)
            .iter()
            .any(|published| published == &descriptor),
        "the published document carries the exact ready descriptor"
    );
    let mut after = survivors.to_vec();
    after.push(descriptor.user.as_str());
    assert_eq!(
        native_count(&admin, "system.users", &after).await,
        8,
        "the replacement fills the freed slot and no more"
    );
    assert_eq!(native_count(&admin, "system.databases", &after).await, 8);
    let replaced = ReaderManifest::load(&manifest).expect("replacement document");
    for user in &others {
        assert!(
            replaced
                .restricted_password_for_surface(ch, user)
                .is_some_and(|password| password != prior_password),
            "{user}'s credential was lost or reused the withdrawn password"
        );
    }
    assert_eq!(
        replaced.restricted_password_for_surface(&ch_b, &b_descriptor.user),
        Some(b_password.as_str()),
        "the cutover changed project B's credential"
    );

    // The published credential serves exactly its rows.
    let factory = ReaderFactory::mounted(&ch_url, &manifest).expect("mounted factory");
    let capability = factory
        .capability(&project_a, &access, Some(&descriptor))
        .expect("restricted capability");
    assert_eq!(
        restricted_count(&capability, &descriptor.sources.events).await,
        3
    );
    let docs: Vec<Doc> = capability
        .client()
        .query(&format!(
            "SELECT toString(properties) AS properties FROM {}",
            descriptor.sources.events
        ))
        .fetch_all()
        .await
        .expect("properties");
    assert_eq!(docs.len(), 3);
    let releases: Vec<GrantedRelease> = capability
        .client()
        .query(&format!(
            "SELECT release FROM {}",
            descriptor.sources.events
        ))
        .fetch_all()
        .await
        .expect("release column");
    assert_eq!(releases.len(), 3);
    assert!(releases.iter().all(|row| row.release == "1.0.0"));
    let who: Who = capability
        .client()
        .query("SELECT currentUser() AS user")
        .fetch_one()
        .await
        .expect("reader identity");
    assert_eq!(who.user, descriptor.user);
}

/// A failed publication leaves the previous document mounted. `--prune` must
/// read that document, not the in-memory one, and refuse to delete a surface
/// whose credential it still publishes.
#[tokio::test]
async fn prune_refuses_a_surface_the_published_document_still_carries() {
    let Some(db_url) = service("TURMERIC_DATABASE_URL") else {
        return;
    };
    let Some(ch_url) = service("TURMERIC_CLICKHOUSE_URL") else {
        return;
    };
    let suffix = Uuid::new_v4().simple().to_string();
    let name = format!("tpru_{}", &suffix[..24]);
    let mut connector = sqlx::PgConnection::connect(&db_url)
        .await
        .expect("postgres");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut connector)
        .await
        .expect("create database");
    let mut isolated = url::Url::parse(&db_url).expect("database url");
    isolated.set_path(&name);
    let db_url = isolated.to_string();
    let control = Control::connect(&db_url).await.expect("control");
    control.migrate().await.expect("control migrations");
    let admin = turmeric_store::client(&ch_url, "default", "");
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("clickhouse schema");
    let config = config(&db_url, &ch_url);
    let dir = TempDir(std::env::temp_dir().join(format!("turmeric-prune-{suffix}")));
    std::fs::create_dir_all(&dir.0).unwrap();
    let manifest = dir.0.join("readers.json");

    let org = control
        .create_org(&format!("prune-{suffix}"), "Prune", &Actor::Platform)
        .await
        .expect("org");
    let ch = format!("synp{}", &suffix[..16]);
    let project = project(&control, org.id, "prune-a", &ch).await;
    let member = control
        .add_member(
            org.id,
            &format!("member-{suffix}"),
            "m@prune.test",
            Role::Member,
            &Actor::Platform,
        )
        .await
        .expect("member");
    let policy = control
        .create_access_policy(
            project.id,
            policy_value("env0", &[], &["events.release"]),
            &Actor::Platform,
        )
        .await
        .expect("policy");
    control
        .assign_access_policy(
            project.id,
            AccessSubject::Member(member.id),
            policy.id,
            &Actor::Platform,
        )
        .await
        .expect("assign");

    let routine = [
        "bootstrap",
        "clickhouse-sync",
        "--project",
        ch.as_str(),
        "--manifest",
        manifest.to_str().unwrap(),
    ];
    succeeded(&cli(&config.0, &routine));
    let mut cleanup = LifecycleCleanup {
        ch_url: ch_url.clone(),
        project: project.clone(),
        surfaces: Vec::new(),
    };
    cleanup.track(&document_surfaces(&manifest, &ch));
    let published = document_surfaces(&manifest, &ch);
    assert_eq!(published.len(), 1);

    // Stage the prior layout for the same authority, as the withdrawal test
    // does: the published descriptor carries the previous schema revision
    // under a different username, and its native objects exist.
    let current = published[0].clone();
    let prior_user = format!("{}priorlayout1", &current.user[..current.user.len() - 12]);
    let mut prior = current.clone();
    prior.schema_revision = RESTRICTED_SCHEMA_REVISION - 1;
    prior.user = prior_user.clone();
    prior.sources.events = format!("{prior_user}.events");
    prior.sources.replay = format!("{prior_user}.replay_index");
    deprovision_restricted_descriptor(&admin, &project, &current)
        .await
        .expect("drop the current-layout surface");
    admin
        .query(&format!("CREATE USER {prior_user}"))
        .execute()
        .await
        .expect("stage the prior-layout user");
    admin
        .query(&format!("CREATE DATABASE {prior_user}"))
        .execute()
        .await
        .expect("stage the prior-layout database");
    cleanup.track(std::slice::from_ref(&prior));
    let mut staged = ReaderManifest::load(&manifest).expect("published document");
    staged
        .set_restricted(&prior, "prior-secret")
        .expect("publish the prior layout");
    staged.write(&manifest).expect("write the staged document");

    // A run whose publication fails: the manifest directory is read-only, so
    // the atomic write inside the sync fails after the displaced surface was
    // already retired in memory. The mount still serves the prior credential,
    // and prune must refuse to delete what that document still publishes.
    let set_mode = |mode: u32| {
        let mut permissions = std::fs::metadata(&dir.0)
            .expect("manifest directory")
            .permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, mode);
        std::fs::set_permissions(&dir.0, permissions).expect("set the directory mode");
    };
    set_mode(0o500);
    // A root test process writes through the mode, so the publication would
    // succeed and the scenario under test would never happen.
    let blocked = ReaderManifest::load(&manifest)
        .expect("readable mount")
        .write(&manifest)
        .is_err();
    let refused = cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--project",
            &ch,
            "--manifest",
            manifest.to_str().unwrap(),
            "--prune",
        ],
    );
    set_mode(0o700);
    if !blocked {
        eprintln!("skipping: this process can write a read-only directory");
        return;
    }
    assert!(
        !refused.status.success(),
        "prune must refuse a surface the published document still carries"
    );
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("published document still carries the credential"),
        "{stderr}"
    );
    assert!(
        user_exists(&admin, &prior_user).await,
        "the still-published surface was deleted"
    );
    assert!(
        document_surfaces(&manifest, &ch)
            .iter()
            .any(|descriptor| descriptor.user == prior_user),
        "the failed publication left the mount serving the prior credential"
    );
}

/// A new surface whose publication cannot fit the manifest bound is dropped
/// again: the run fails naming it, and no native user or database it created
/// survives outside the document prune reads.
#[tokio::test]
async fn a_surface_the_manifest_cannot_carry_is_dropped() {
    let Some(db_url) = service("TURMERIC_DATABASE_URL") else {
        return;
    };
    let Some(ch_url) = service("TURMERIC_CLICKHOUSE_URL") else {
        return;
    };
    let suffix = Uuid::new_v4().simple().to_string();
    let name = format!("troo_{}", &suffix[..24]);
    let mut connector = sqlx::PgConnection::connect(&db_url)
        .await
        .expect("postgres");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&mut connector)
        .await
        .expect("create database");
    let mut isolated = url::Url::parse(&db_url).expect("database url");
    isolated.set_path(&name);
    let db_url = isolated.to_string();
    let control = Control::connect(&db_url).await.expect("control");
    control.migrate().await.expect("control migrations");
    let admin = turmeric_store::client(&ch_url, "default", "");
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("clickhouse schema");
    let config = config(&db_url, &ch_url);
    let dir = TempDir(std::env::temp_dir().join(format!("turmeric-room-{suffix}")));
    std::fs::create_dir_all(&dir.0).unwrap();
    let manifest = dir.0.join("readers.json");
    let org = control
        .create_org(&format!("room-{suffix}"), "Room", &Actor::Platform)
        .await
        .expect("org");
    let ch = format!("synr{}", &suffix[..16]);
    let project = project(&control, org.id, "room-a", &ch).await;
    let member = control
        .add_member(
            org.id,
            &format!("member-{suffix}"),
            "m@room.test",
            Role::Member,
            &Actor::Platform,
        )
        .await
        .expect("member");
    let policy = control
        .create_access_policy(project.id, policy_value("prod", &[], &[]), &Actor::Platform)
        .await
        .expect("policy");
    control
        .assign_access_policy(
            project.id,
            AccessSubject::Member(member.id),
            policy.id,
            &Actor::Platform,
        )
        .await
        .expect("assign");
    succeeded(&cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--project",
            &ch,
            "--manifest",
            manifest.to_str().unwrap(),
        ],
    ));
    let published = document_surfaces(&manifest, &ch);
    assert_eq!(published.len(), 1);
    let mut cleanup = LifecycleCleanup {
        ch_url: ch_url.clone(),
        project: project.clone(),
        surfaces: published.clone(),
    };
    // The document is filled with retired entries up to the byte bound, so
    // the next surface's publication cannot fit: the refusal under test.
    let mut document = ReaderManifest::load(&manifest).expect("published document");
    let mut filler = published[0].clone();
    filler.authority_id = "x".repeat(128);
    filler.restriction_digest = "d".repeat(64);
    let mut added = 0usize;
    for index in 0..10_000 {
        filler.user = format!("turmeric_r_{ch}f{index:05}");
        filler.sources.events = format!("{}.events", filler.user);
        filler.sources.replay = format!("{}.replay_index", filler.user);
        filler.sources.identity = format!("person_identity_{ch}");
        document.retire_displaced(&filler).expect("retire filler");
        if document.to_bytes().is_err() {
            document.forget_retired(&filler);
            break;
        }
        added += 1;
    }
    assert!(added > 0, "the document accepted no filler");
    document
        .write(&manifest)
        .expect("write the filled document");
    let member_b = control
        .add_member(
            org.id,
            &format!("member-b-{suffix}"),
            "b@room.test",
            Role::Member,
            &Actor::Platform,
        )
        .await
        .expect("second member");
    let policy_b = control
        .create_access_policy(
            project.id,
            policy_value("staging", &[], &[]),
            &Actor::Platform,
        )
        .await
        .expect("second policy");
    control
        .assign_access_policy(
            project.id,
            AccessSubject::Member(member_b.id),
            policy_b.id,
            &Actor::Platform,
        )
        .await
        .expect("assign second");
    let refused = cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--project",
            &ch,
            "--manifest",
            manifest.to_str().unwrap(),
        ],
    );
    assert!(
        !refused.status.success(),
        "a surface the manifest cannot carry must fail the run"
    );
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("cannot carry surface") && stderr.contains("it was dropped"),
        "{stderr}"
    );
    assert!(
        user_exists(&admin, &published[0].user).await,
        "the existing surface was deleted"
    );
    let prefix = published[0].user[..published[0].user.len() - 12].to_owned();
    let users = admin
        .query("SELECT count() AS n FROM system.users WHERE startsWith(name, ?)")
        .bind(&prefix)
        .fetch_one::<Count>()
        .await
        .expect("surface users")
        .n;
    assert_eq!(users, 1, "the refused surface left a native user behind");
    cleanup.track(&document_surfaces(&manifest, &ch));
}

/// `--withdraw-stale` with `--cutover` would publish the empty document a
/// cutover builds from an unreadable manifest and provision nothing.
#[test]
fn withdraw_stale_conflicts_with_cutover() {
    let config = config("postgres://unused", "http://unused");
    let manifest = std::env::temp_dir().join(format!("turmeric-flags-{}.json", Uuid::new_v4()));
    let output = cli(
        &config.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--manifest",
            manifest.to_str().unwrap(),
            "--cutover",
            "--withdraw-stale",
        ],
    );
    assert!(
        !output.status.success(),
        "the flags must conflict before any connection"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("cannot be used with") || stderr.contains("conflicts with"),
        "{stderr}"
    );
}

#[test]
fn missing_only_flags_are_bounded() {
    let config = config("postgres://unused", "http://unused");
    let manifest = std::env::temp_dir().join(format!("turmeric-flags-{}.json", Uuid::new_v4()));
    let manifest_arg = manifest.to_str().unwrap();

    for args in [
        vec!["bootstrap", "clickhouse-sync", "--missing-only"],
        vec![
            "bootstrap",
            "clickhouse-sync",
            "--manifest",
            manifest_arg,
            "--missing-only",
            "--rotate",
            "--project",
            "acme",
        ],
        vec![
            "bootstrap",
            "clickhouse-sync",
            "--manifest",
            manifest_arg,
            "--missing-only",
            "--cutover",
        ],
        vec![
            "bootstrap",
            "clickhouse-sync",
            "--manifest",
            manifest_arg,
            "--missing-only",
            "--prune",
        ],
        vec![
            "bootstrap",
            "clickhouse-sync",
            "--manifest",
            manifest_arg,
            "--missing-only",
            "--withdraw-stale",
        ],
    ] {
        let output = cli(&config.0, &args);
        assert!(
            !output.status.success(),
            "expected failure for args {args:?}"
        );
    }
}

/// `--missing-only` provisions projects missing from the manifest without
/// running schema migration or rewriting existing entries, and exits cleanly
/// when every project already has a credential.
#[tokio::test]
async fn missing_only_provisions_only_absent_projects() {
    let Some(db_url) = service("TURMERIC_DATABASE_URL") else {
        return;
    };
    let Some(ch_url) = service("TURMERIC_CLICKHOUSE_URL") else {
        return;
    };
    let suffix = Uuid::new_v4().simple().to_string();
    let db_name = format!("tsync_mo_{}", &suffix[..20]);
    let mut connector = sqlx::PgConnection::connect(&db_url)
        .await
        .expect("postgres");
    sqlx::query(&format!("CREATE DATABASE {db_name}"))
        .execute(&mut connector)
        .await
        .expect("create database");
    let mut isolated = url::Url::parse(&db_url).expect("database url");
    isolated.set_path(&db_name);
    let db_url = isolated.to_string();
    let control = Control::connect(&db_url).await.expect("connect control");
    control.migrate().await.expect("control migrations");
    let admin = turmeric_store::client(&ch_url, "default", "");
    turmeric_store::migrate(&admin, &control)
        .await
        .expect("clickhouse schema");

    let org = control
        .create_org(
            &format!("mo-{}", &suffix[..16]),
            "Missing Only",
            &Actor::Platform,
        )
        .await
        .expect("create org")
        .id;
    let first = project(
        &control,
        org,
        &format!("first-{}", &suffix[..12]),
        &format!("moa{}", &suffix[..16]),
    )
    .await;
    let dir = TempDir(std::env::temp_dir().join(format!("turmeric-mo-{suffix}")));
    std::fs::create_dir_all(&dir.0).expect("manifest dir");
    let manifest = dir.0.join("credentials.json");
    let cfg = config(&db_url, &ch_url);

    // Initial full sync covers schema + first project.
    succeeded(&cli(
        &cfg.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--project",
            &first.ch_project_id,
            "--manifest",
            manifest.to_str().unwrap(),
        ],
    ));
    let before = ReaderManifest::load(&manifest).expect("manifest after first sync");
    let first_pw = before
        .project_password(&first.ch_project_id)
        .expect("first password")
        .to_owned();
    let before_bytes = std::fs::read(&manifest).expect("before bytes");

    // No-op missing-only succeeds without touching ClickHouse or rewriting the file.
    let unreachable_cfg = config(&db_url, "http://127.0.0.1:1");
    let noop = cli(
        &unreachable_cfg.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--manifest",
            manifest.to_str().unwrap(),
            "--missing-only",
        ],
    );
    succeeded(&noop);
    let noop_stderr = String::from_utf8_lossy(&noop.stderr);
    assert!(noop_stderr.contains("0 missing"), "{noop_stderr}");
    assert_eq!(
        std::fs::read(&manifest).expect("after noop bytes"),
        before_bytes,
        "no-op missing-only must not rewrite the manifest"
    );

    // Adding a second project provisions only the second project and preserves the first.
    let second = project(
        &control,
        org,
        &format!("second-{}", &suffix[..12]),
        &format!("mob{}", &suffix[..16]),
    )
    .await;
    succeeded(&cli(
        &cfg.0,
        &[
            "bootstrap",
            "clickhouse-sync",
            "--manifest",
            manifest.to_str().unwrap(),
            "--missing-only",
        ],
    ));
    let after = ReaderManifest::load(&manifest).expect("manifest after missing-only");
    assert_eq!(
        after.project_password(&first.ch_project_id),
        Some(first_pw.as_str()),
        "existing project reader password must stay unchanged"
    );
    assert!(
        after.project_password(&second.ch_project_id).is_some(),
        "missing project must be provisioned"
    );

    assert!(user_exists(&admin, &format!("turmeric_ro_{}", second.ch_project_id)).await);
    let _ = turmeric_chaccess::deprovision(&admin, &first).await;
    let _ = turmeric_chaccess::deprovision(&admin, &second).await;
}

async fn user_exists(admin: &Client, user: &str) -> bool {
    admin
        .query("SELECT count() AS n FROM system.users WHERE name = ?")
        .bind(user)
        .fetch_one::<Count>()
        .await
        .expect("user count")
        .n
        == 1
}

async fn native_count(admin: &Client, table: &str, names: &[&str]) -> u64 {
    let mut total = 0;
    for name in names {
        total += admin
            .query(&format!("SELECT count() AS n FROM {table} WHERE name = ?"))
            .bind(name)
            .fetch_one::<Count>()
            .await
            .expect("native count")
            .n;
    }
    total
}

/// Retires every surface this test provisioned and refunds its ledger rows,
/// including when an assertion panics. Both operations are idempotent, so the
/// explicit success path and this guard can run in either order.
///
/// `Drop` runs inside the test's runtime, which cannot be blocked on, so the
/// guard owns a dedicated thread and runtime with its own admin client. The
/// test's client drives its connections on the test runtime and must not be
/// reused here.
struct LifecycleCleanup {
    ch_url: String,
    project: Project,
    surfaces: Vec<RestrictedDescriptor>,
}

impl LifecycleCleanup {
    fn track(&mut self, descriptors: &[RestrictedDescriptor]) {
        for descriptor in descriptors {
            if !self
                .surfaces
                .iter()
                .any(|known| known.user == descriptor.user)
            {
                self.surfaces.push(descriptor.clone());
            }
        }
    }
}

impl Drop for LifecycleCleanup {
    fn drop(&mut self) {
        let surfaces = std::mem::take(&mut self.surfaces);
        if surfaces.is_empty() {
            return;
        }
        let url = self.ch_url.clone();
        let project = self.project.clone();
        let thread = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("cleanup runtime");
            runtime.block_on(async move {
                let admin = turmeric_store::client(&url, "default", "");
                for descriptor in surfaces {
                    let _ = deprovision_restricted_descriptor(&admin, &project, &descriptor).await;
                    let _ = release_test_materializations(&admin, &descriptor.user).await;
                }
            });
        });
        if thread.join().is_err() {
            eprintln!("restricted lifecycle cleanup panicked");
        }
    }
}

fn document_surfaces(path: &Path, project: &str) -> Vec<RestrictedDescriptor> {
    ReaderManifest::load(path)
        .map(|document| document.restricted_descriptors(project))
        .unwrap_or_default()
}
async fn restricted_descriptor_present(
    control: &Control,
    admin: &Client,
    project: &Project,
    member: Uuid,
) -> RestrictedDescriptor {
    let access = control
        .resolve_subject_access(project.id, AccessSubject::Member(member))
        .await
        .expect("effective access");
    restricted_descriptor(admin, project, &access)
        .await
        .expect("readiness")
        .expect("ready descriptor")
}
